//! Restoring a database in place (SPEC §5.9).
//!
//! A restore is an operation on the same database id: its log, its vault and its descendants go on, and the
//! history after the restore's time reads as never written from the `Restored` record on.
//! A restore cannot be undone; a fork of the head before it, which `keep_undone` takes, can be read afterwards.

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot};
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use rtdb_log::{checked_head, fenced_end, log_anomaly, restorable_floor::RestorableFloor, write_anomaly};
use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_fold_persisted::history::Restore;
use rtdb_unit_store::receipt_seals;
use rtdb_history::frame_header::RestoredRecordOpening;
use rtdb_history::lineage::{KeptFork, restore::{ExactRestoreCut, RestoreCutProof, RestoreScopeChange, RestoredCutSeal}};
use rtdb_log::sealed_frame::{SealedBirth, SealedRestore};
use rtdb_log::writer_seal::WriterSeal;
use serde::{Deserialize, Serialize};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use logkeeper_contract::{Head, HeadVersion, Lsn, Next, Refusal, Sealed, SegmentRef, Versioned};
use rtdb_log::DatabaseLog;
use rtdb_store::register::{Cell, Db};
use rtdb_value::coord::{TerminalCut, Version};

use super::{AppendAuthority, fork::{ForkHistory, Forks}};
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{Entry, next}};
use rtdb_log::scoped_head::{HeadObservation, RecordedCut, RestoreTurn};
use super::cut_evidence::archive_range;
use rtdb_tx::log_entry::RecordLog;

use rtdb_tx::replay::Committed;

/// What [`Forks::restore_to`] did: the time the database now reads as of, the root published through `at`
/// that the restore started from, whose top-page digest is `root`, and the fork that keeps the head from before the
/// restore, with the name the control plane binds it to. A restore at the head's own time changes nothing, keeps
/// nothing and reports that time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub cap: Timestamp,
    pub at: u64,
    pub root: [u8; 32],
    pub kept: Option<KeptFork>,
}

impl Forks<'_> {
    /// Publishes the authenticated restore marker of the `Restored` frame this database's log holds at `at`, as the restore of
    /// one log publishes the marker its append returned: the sealed restore opening recorded under the database's receipt seals,
    /// then the head's last restore, which a named head read takes its incarnation generation's low word from (round 54).
    /// A database of more than one shard appends its `Restored` through home's log, whose append keeps no opening, so its
    /// restore (SHARD-v2 R60 §4, L6) reads the opening back from the frame it appended and publishes it here.
    pub async fn publish_restore_marker(&mut self, at: Lsn) -> Result<()> {
        let writer_epoch = if self.database.is_sharded() {
            self.database.retention_authority()?
        } else {
            self.database.authority()?
        };
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let segment = seat.log.segment_holding(at).await.map_err(log_anomaly)?.ok_or_else(invalid_restore)?;
        let page = seat.log.segments.read(&segment, at, 1).await.map_err(log_anomaly)?;
        let record = match page.records.into_iter().next() {
            Some((found, record)) if found == at => record,
            _ => return Err(invalid_restore()),
        };
        let plain = seat.log.segments.plain_batch(&segment, at).await.map_err(log_anomaly)?;
        let opening = self.database.db_log.open_restore_opening(at, &record, &segment, &plain).await
            .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
        let batch = seat.log.frame_batch(&segment, at).await?;
        let seal = batch.witness.seal.ok_or_else(invalid_restore)?;
        let index = at.0.checked_sub(seal.previous_last.0 + 1).ok_or_else(invalid_restore)? as usize;
        let frame = batch.frames.get(index).cloned().ok_or_else(invalid_restore)?;
        let last_restore = rtdb_log::sealed_frame::SealedRestore { sealed: batch.witness, frame, opening };
        last_restore.verify(&seat.log.db, seat.log.facts())?;
        let seat_log = seat.log.clone();
        let publication = self.database.flush_read().publications_under(writer_epoch).publication();
        receipt_seals::record_restore_opening(
            publication.store.as_ref(), &self.database.options.domain, self.database.options.database,
            &last_restore, seat_log.facts(),
        ).await?;
        publication.keys.publish().await?;
        if let Some(registers) = &seat_log.scoped_heads {
            registers.publish_last_restore(&seat_log.db, &last_restore).await?;
        }
        Ok(())
    }

    /// Restores this database in place to system time `time` in its restorable range. A database of more than one shard restores
    /// through its shard runtime ([`super::plane::Plane::restore`], SHARD-v2 R60 §4); what follows is the one log's restore.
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
        // §2.10-H.19 G10, U13: the restore holds `HOLD(lineage)` from before its first read to after its last write.
        let party = self.database.take_restore_hold_party().await?;
        let restored = self.restore_under_party(time, keep_undone).await;
        party.release().await;
        restored
    }

    async fn restore_under_party(&mut self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        // SHARD-v2 R60 §4: a database of more than one shard restores across every owner, through its shard runtime. One woken at
        // N = 1 after merging every owner back keeps only the trail of its `Place`s and the masks of its merges, and restores its own
        // root as any database of one shard does (R60 P1 §8).
        if self.database.is_sharded() {
            return self.database.order_restore(time, keep_undone).await;
        }
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            let log = &self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
            let observed = log.observe_head().await.map_err(log_anomaly)?;
            let (floor, _) = self.database.fork_history().restore_floor(log, &observed).await?;
            if observed.head.annex.is_empty() && floor.time_micros.is_some_and(|floor| time.0 < floor) {
                return Err(retired_restore_cut());
            }
            let position = self.database.fork_history().resolve_restore_time(log, time).await?.position;
            if position < floor.position {
                return Err(retired_restore_cut());
            }
            self.require_restorable_lane_history(log, &observed.head, Version(position), floor.position).await?;
            rtdb_fold_persisted::ledger::retirement::require_lineage_basis(
                self.database.store.as_ref(), &self.database.options.domain, self.database.options.database, position,
            ).await?;
            let point = match self.flushed_point(time).await? {
                Undo::Nothing(unchanged) => return Ok(unchanged),
                Undo::Above(point) => point,
            };
            let (through, root) = point.registered.identity();
            let kept = keep_undone.map(|name| self.kept_fork(name, through.0)).transpose()?;
            if let Some(kept) = &kept {
                let pinned = rtdb_history::lineage::ForkPinned::new(kept.child, through, root);
                let pinned = rtdb_value::schema::Framed::encode(&pinned)?.into_untyped();
                point.head.meta.fold_control(&pinned, point.head.meta.head().basis.position())?;
                let store = self.database.store.as_ref();
                let parent = point.registered.database();
                let child = kept.child.uuid();
                rtdb_unit_store::crypt::lineage::open_edge(store, parent, child, self.database.options.wall.now().as_micros(), Some((through.0, root))).await?;
                rtdb_unit_store::crypt::lineage::root_edge(store, parent, child, through.0, root).await?;
            }
            let previous_marker = point.head.meta.last_restore_marker();
            let at_lsn = self.database.write_state.writer.as_ref().ok_or_else(rtdb_log::no_writer)?.next;
            let at_version = self.database.state().stream.version(at_lsn)?;
            let restore = Restore {
                position, cap: point.cap, at: at_version.0, through: through.0, root,
                kept: kept.as_ref().map(|kept| rtdb_fold_persisted::history::KeptFork { child: kept.child.0, name: kept.name.clone() }),
                scope_change: None,
                previous_marker: previous_marker.map(|marker| marker.0),
            };
            let time = self.database.commit_time().await?;
            let census = point.head.census_at_restore(&restore, time, &self.database.buffers, &self.database.options.memory).await?;
            let digest = self.database.persist_census_snapshot(writer_epoch, at_lsn.0, &census).await?;
            let restored_section = rtdb_history::lineage::Restored {
                cap: point.cap.0, position: rtdb_value::coord::Version(position), at: through, root, kept: kept.clone(), scope_change: None,
                previous_marker,
            };
            let census_section = rtdb_fold_persisted::sections::CensusSnapshot {
                entries: vec![rtdb_fold_persisted::sections::PersistedCensus {
                    shard: rtdb_format::log_record::shard::ShardId::HOME, digest,
                }],
            };
            let sections = rtdb_history::Entry::new(vec![
                rtdb_value::schema::Framed::encode(&restored_section)?.into_untyped(),
                rtdb_value::schema::Framed::encode(&census_section)?.into_untyped(),
            ])?;
            let restore_opening = self.database.writes().append_restore(writer_epoch, sections).await?;
            if let Some(opening) = restore_opening
                && let Some(seat) = self.database.db_log.seat()
                && let Some(segment) = seat.log.segment_holding(at_lsn).await.map_err(log_anomaly)?
            {
                let batch = seat.log.frame_batch(&segment, at_lsn).await?;
                let seal = batch.witness.seal.ok_or_else(invalid_restore)?;
                let index = at_lsn.0.checked_sub(seal.previous_last.0 + 1).ok_or_else(invalid_restore)? as usize;
                let frame = batch.frames.get(index).cloned().ok_or_else(invalid_restore)?;
                let last_restore = rtdb_log::sealed_frame::SealedRestore {
                    sealed: batch.witness,
                    frame,
                    opening,
                };
                last_restore.verify(&seat.log.db, seat.log.facts())?;
                let seat_log = seat.log.clone();
                let publication = self.database.flush_read().publications_under(writer_epoch).publication();
                receipt_seals::record_restore_opening(
                    publication.store.as_ref(), &self.database.options.domain, self.database.options.database,
                    &last_restore, seat_log.facts(),
                ).await?;
                publication.keys.publish().await?;
                if let Some(registers) = &seat_log.scoped_heads {
                    registers.publish_last_restore(&seat_log.db, &last_restore).await?;
                }
            }
            let seat_log = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log.clone();
            self.reconcile_awake_row_deadlines(&seat_log, restore.position, restore.cap, restore.at, time).await?;
            rtdb_unit_store::held_answers::HeldAnswers::new(std::sync::Arc::clone(&self.database.store), self.database.options.database)
                .retire_before(restore.at).await?;
            self.database.flush_read().register_roots(writer_epoch, None).await?;
            // Jobs planned at the root before the restore read its files uncapped, so the next root must name the caps.
            if let Err(error) = self.database.flush_writer().publish_catalog(writer_epoch).await {
                tracing::warn!(code = %error.code.name, "The publish after a restore did not finish; the next flush publishes the caps");
            }
            Ok(Restored { cap: point.cap, at: through.0, root, kept })
        }).await
    }

    /// The head a restore to `time` undoes, flushed and published as [`Forks::fork_point`] leaves it, with no
    /// row above its root: the only head a `Restored` is appended from.
    async fn flushed_point(&mut self, time: Timestamp) -> Result<Undo> {
        let (registered, cap) = self.local_fork_point(time).await?;
        let (at, root) = registered.identity();
        let Some(cap) = cap else {
            return Ok(Undo::Nothing(Restored { cap: time, at: at.0, root, kept: None }));
        };
        let head = self.database.state().transactions.head().clone();
        if !head.live().last_writes().is_empty() {
            return Err(Anomaly::from_code(crate::errors::RESTORE_UNFLUSHED,
                "Rows remain above the restore's flush; restore again"));
        }
        Ok(Undo::Above(FlushedPoint { head, registered, cap }))
    }

    /// The fork that keeps the head at `at` under `name`. Refuses `rtdb/name-taken` when an earlier restore's kept fork
    /// holds the name and is still pinned here; whether any other database holds it only the control plane can see,
    /// and it checks that when it binds the name.
    fn kept_fork(&self, name: String, at: u64) -> Result<KeptFork> {
        kept_fork_at(&self.database.state().transactions.head().meta, self.database.options.database, name, at)
    }

    pub async fn restore_cold(&mut self, log: &DatabaseLog, time: Timestamp, expected: HeadVersion) -> Result<(Versioned<Head>, Restored)> {
        let retry_digest = Sha256::new().chain_update(b"rtdb.restore-cold/time")
            .chain_update(expected.0.to_be_bytes()).chain_update(time.0.to_be_bytes()).finalize().into();
        let base = match log.scoped_heads.as_ref() {
            Some(registers) => registers.restore_state(&log.db, retry_digest, expected.0).await.map_err(log_anomaly)?,
            None => None,
        };
        let head = match base {
            Some((base, _)) => base,
            None => log.head().await.map_err(log_anomaly)?,
        };
        if head.version != expected { return Err(head_moved()); }
        let parked = self.open_restore_base(log, &head).await?.ok_or_else(unrooted_restore)?;
        let to = self.database.fork_history().resolve_restore_time(log, time).await?;
        let scope = RestoreScopeChange {
            database: log.database().into_bytes(), retry_digest, predecessor_epoch: expected.0,
            successor_epoch: successor_epoch(expected)?, pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(),
            cut_time_micros: None, proof: None, kept_database: None,
        };
        let (head, recorded) = self.restore_cold_cut(log, to, expected, scope, None).await?;
        Ok((head, Restored {
            cap: recorded.map_or(time, |recorded| recorded.restore.cap),
            at: parked.root_publish.through.0, root: parked.root_publish.root, kept: None,
        }))
    }

    /// The private segment's only batch is the restore record. A retry fences the segment, then reads back any record
    /// the fence recovered. The cut proof and the Exact marker are durable before the successor becomes visible.
    pub async fn restore_cold_cut(
        &mut self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange,
        custody_edep: Option<u64>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let log = log.for_restore(RestoreTurn {
            db: log.db.clone(), retry: scope.retry_digest, predecessor_epoch: scope.predecessor_epoch, parking: false,
        });
        // §2.10-H.19 G10: a parked issuer's restore takes `HOLD(lineage)` as an awake one's does.
        let party = self.database.take_restore_hold_party().await?;
        let restored = Box::pin(self.restore_private(&log, to, expected, scope, custody_edep)).await;
        party.release().await;
        restored
    }

    async fn restore_private(
        &mut self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange,
        custody_edep: Option<u64>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        if self.database.write_state.writer.is_some() {
            return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE, "An awake writer restores with restore_to"));
        }
        if scope.database != log.database().into_bytes() || scope.pool != log.db.pool.name.as_str() || scope.cell != log.db.cell.as_str() {
            return Err(invalid_restore());
        }
        self.database.check_quarantine(log).await?;
        let retry = scope.retry_digest;
        let mut saved = self.database.fork_history().recorded_restore(retry).await?;
        let saved_head = self.database.fork_history().recorded_stamped_head(retry).await?;
        let pending = match log.scoped_heads.as_ref() {
            Some(registers) => registers.restore_state(&log.db, retry, scope.predecessor_epoch).await.map_err(log_anomaly)?,
            None => None,
        };
        let (base, working) = match pending {
            Some(heads) => heads,
            None => {
                if saved.is_some() || saved_head.is_some() { return Ok((log.head().await.map_err(log_anomaly)?, saved)); }
                match &log.scoped_heads {
                    Some(registers) => registers.begin_restore(&log.db, expected, retry, scope.predecessor_epoch)
                        .await.map_err(log_anomaly)?,
                    None => {
                        let head = log.head().await.map_err(log_anomaly)?;
                        if head.version != expected { return Err(head_moved()); }
                        (head.clone(), head)
                    }
                }
            }
        };
        rtdb_log::head_annex::HeadAnnex::decode(&base.annex).ok_or_else(|| log_anomaly(Refusal::Corrupted))?;
        if working.version > base.version && matches!(working.value, Head::Cold(..)) {
            if let Some(recorded) = &saved_head {
                self.expose_stamped_head(log, &working, recorded).await?;
                return Ok((working, None));
            }
            if saved.is_none() {
                saved = self.database.fork_history().recorded_restore(retry).await?;
            }
            let recorded = saved.as_ref().ok_or_else(invalid_restore)?;
            self.expose_restore(log, &working, recorded).await?;
            return Ok((working, saved));
        }
        let scope = RestoreScopeChange { successor_epoch: successor_epoch(base.version)?, ..scope };

        let opened = self.open_restore_base(log, &base).await;
        if opened.is_ok() && self.database.fork_history().at_restore_head(Version(to.position)) && let Some(cover) = custody_edep {
            let exact = self.database.fork_history().exact_restore_cut(log, to).await;
            if exact.as_ref().is_err_and(|error| matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Incorrect))
                && let Some(registers) = &log.scoped_heads
            {
                registers.cancel_unstarted_restore(&log.db, retry).await.map_err(log_anomaly)?;
            }
            let (time, _) = exact?;
            let head = self.append_stamped_head(log, &base, working, opened?.as_ref(), &scope, Version(to.position), time, cover.clone()).await?;
            return Ok((head, None));
        }
        let parked = match opened {
            Ok(Some(parked)) => parked,
            Ok(None) => {
                let exact = self.database.fork_history().exact_restore_cut(log, to).await;
                if let Some(registers) = &log.scoped_heads {
                    registers.cancel_unstarted_restore(&log.db, retry).await.map_err(log_anomaly)?;
                }
                exact?;
                return Ok((base, None));
            }
            Err(error) => {
                if matches!(error.category(), AnomalyCategory::Unsupported | AnomalyCategory::Incorrect)
                    && let Some(registers) = &log.scoped_heads
                {
                    registers.cancel_unstarted_restore(&log.db, retry).await.map_err(log_anomaly)?;
                }
                return Err(error);
            }
        };
        let at = next(parked.through)?;
        let hold_gate = self.database.family_hold_gate(log.database(), scope.successor_epoch, parked.through);
        let recovered = Self::recover_restore_frame(log, &working, at).await?;
        // §2.10-H.19 G11 step 4: a working segment fenced empty is gated again before the rewind is sent again. Under a
        // standing instance the register returns to its base and the retry is answered `ErasureFenced`; a fenced
        // segment that holds the frame is exposed below, which no gate judges (H.1.1).
        if recovered.is_none() && working.value.segment().is_some() && let Some(gate) = hold_gate.as_deref() {
            match rewind_ticket(gate, at).await {
                Ok(ticket) => ticket.unsent(),
                Err(error) => {
                    if let Some(registers) = &log.scoped_heads {
                        registers.cancel_fenced_empty_restore(&log.db, retry, at, Lsn(at.0 - 1)).await.map_err(log_anomaly)?;
                    }
                    return Err(error);
                }
            }
        }
        let mut private = None;
        let (frame, accepted, restore_opening) = match &recovered {
            Some((segment, _, frame)) => {
                let batch = log.segments.plain_batch(segment, at).await.map_err(log_anomaly)?;
                let accepted = self.database.db_log.open_frame(at, frame, segment, &batch).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
                let opening = self.database.db_log.open_restore_opening(at, frame, segment, &batch).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
                (frame.clone(), accepted, opening)
            },
            None => {
                let history = self.database.fork_history();
                let exact: Result<_> = async {
                    let exact = history.exact_restore_cut(log, to).await?;
                    let floor = RestorableFloor::from_head(&base).map_err(log_anomaly)?.position;
                    self.require_restorable_lane_history(log, &base, Version(to.position), floor).await?;
                    Ok(exact)
                }.await;
                let unchanged = history.at_restore_head(Version(to.position));
                if exact.is_err() || unchanged {
                    if let Some(registers) = &log.scoped_heads
                        && (unchanged || exact.as_ref().is_err_and(|error| matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Incorrect)))
                    {
                        registers.cancel_unstarted_restore(&log.db, retry).await.map_err(log_anomaly)?;
                    }
                    exact?;
                    return Ok((working, None));
                }
                let (time, proof) = exact?;
                let proof = proof.ok_or_else(invalid_restore)?;
                let cap = match (&proof, time) {
                    (RestoreCutProof::ForkBirth(_), None) => history.restore_cap_time(Version(to.position)).await?,
                    _ => time,
                };
                let record_scope = RestoreScopeChange { cut_time_micros: time.map(|time| time.0), proof: Some(proof), ..scope.clone() };
                let cap_time = cap.unwrap_or(Timestamp::MIN);
                let version = self.database.state().stream.version(at)?;
                let previous_marker = self.database.state().transactions.head().meta.last_restore_marker();
                let restore = Restore {
                    position: to.position, cap: cap_time, at: version.0, through: parked.root_publish.through.0, root: parked.root_publish.root,
                    kept: None, scope_change: Some(record_scope.clone()),
                    previous_marker: previous_marker.map(|marker| marker.0),
                };
                let fence = match self.database.options.census_fence_reader.as_ref() {
                    Some(reader) => reader
                        .read(&Cell::new(log.db.cell.as_str()), Db(log.database())).await?
                        .map_or(Timestamp::MIN, Timestamp),
                    None => Timestamp::MIN,
                };
                let time = rtdb_log::KeeperTime::new(log).witness().await?.upper().max(fence);
                let census = self.database.state().transactions.head().census_at_restore(
                    &restore, time, &self.database.buffers, &self.database.options.memory,
                ).await?;
                let epoch = AppendAuthority { epoch: WriterEpoch(scope.successor_epoch) };
                let digest = self.database.persist_census_snapshot(epoch, at.0, &census).await?;
                let restored_section = rtdb_history::lineage::Restored {
                    cap: cap_time.0, position: rtdb_value::coord::Version(to.position), at: parked.root_publish.through,
                    root: parked.root_publish.root, kept: None, scope_change: Some(record_scope),
                    previous_marker,
                };
                let census_section = rtdb_fold_persisted::sections::CensusSnapshot {
                    entries: vec![rtdb_fold_persisted::sections::PersistedCensus {
                        shard: rtdb_format::log_record::shard::ShardId::HOME, digest,
                    }],
                };
                let mut sections = vec![
                    rtdb_value::schema::Framed::encode(&restored_section)?.into_untyped(),
                    rtdb_value::schema::Framed::encode(&census_section)?.into_untyped(),
                ];
                if let Some(cover) = custody_edep {
                    use rtdb_fold_persisted::history::custody_edep::CustodyEdep;
                    sections.push(rtdb_value::schema::Framed::encode(&CustodyEdep(cover))?.into_untyped());
                }
                let sections = rtdb_history::Entry::new(sections)?;
                let mut entry = Entry {
                    epoch: WriterEpoch(scope.successor_epoch), witnessed: Vec::new(), fork: None, sections, coordinates: Default::default(),
                    record: Record::Beacon,
                };
                self.drop_parked_restore_segment(log, &base).await?;
                let seat = Self::reserve_restore_segment(log, working.version, at).await?;
                let frame_log = self.restore_frame_log(log, seat.1.segment(), entry.epoch);
                let frame = self.seal_restore_entry(&frame_log, at, &mut entry).await?;
                private = Some(seat);
                let restore_opening = frame.restore_opening.ok_or_else(invalid_restore)?;
                (frame.record, frame.accepted, restore_opening)
            }
        };
        let expected_previous = self.database.state().transactions.head().meta.last_restore_marker();
        let (entry, charge) = self.database.db_log.decode_charged(at, &accepted)?;
        let Some(restored_section) = entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME) else {
            return Err(invalid_restore());
        };
        let rtdb_history::lineage::Restored { position, at: through, root, scope_change: Some(bound), kept: None, previous_marker, .. } = restored_section.decode()? else {
            return Err(invalid_restore());
        };
        if !frame.masking || position.0 != to.position || through != parked.root_publish.through || root != parked.root_publish.root
            || previous_marker != expected_previous
            || bound.database != scope.database || bound.retry_digest != retry || bound.predecessor_epoch != scope.predecessor_epoch
            || bound.successor_epoch != scope.successor_epoch || bound.pool != scope.pool || bound.cell != scope.cell
            || to.time_micros.is_some_and(|time| Some(time) != bound.cut_time_micros)
            || scope.kept_database.is_some_and(|kept| Some(kept) != bound.kept_database)
        {
            return Err(invalid_restore());
        }
        let stored = rtdb_fold_core::digest::stored_frame_digest(&accepted);
        let digest = rtdb_log::segment_log::commitment::frame_digest(&accepted)?;
        let state = self.database.seat.health.ready_mut().ok_or_else(rtdb_log::no_writer)?;
        state.make_resident(at, &entry).await?;
        state.apply_log(&self.database.db_log, at, entry, charge).await?;
        state.read_back(stored, digest);

        let (hot, segment, keeper_chain) = match recovered {
            Some((segment, chain, _)) => {
                self.drop_parked_restore_segment(log, &base).await?;
                (working, segment, chain)
            }
            None => Self::commit_restore_frame(log, private.ok_or_else(invalid_restore)?, at, frame, hold_gate.as_deref(), retry).await?,
        };
        let seal = {
            let _restore = log.scope_restore_register();
            log.segments.seal_holding(&segment, at).await.map_err(log_anomaly)?
        };
        if seal.previous_last != parked.through || seal.last != at || seal.chain != keeper_chain
            || !seal.verifies_batch(&segment.genesis.header())
        {
            return Err(invalid_restore());
        }
        let marker = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
        let frame_opening = rtdb_log::segment_log::commitment::StoredFrame::opening(&accepted)?;
        let sealed_batch = rtdb_log::sealed_frame::SealedFrames::open(marker.clone(), vec![frame_opening.clone()])?;
        let [frame_proof] = <[rtdb_log::sealed_frame::FrameProof; 1]>::try_from(sealed_batch.frames).map_err(|_| invalid_restore())?;
        let sealed_restore = rtdb_log::sealed_frame::SealedRestore {
            sealed: marker.clone(),
            frame: frame_proof,
            opening: restore_opening,
        };
        let sealed_restore_bytes = sealed_restore.encode(log.facts())?;
        let restore = self.database.state().transactions.head().meta.restores().last().cloned()
            .ok_or_else(invalid_restore)?;
        let recorded = RecordedRestore {
            restore,
            marker: restore_seal(digest, marker)?,
            sealed_restore: sealed_restore_bytes.clone(),
        };
        if saved.as_ref().is_some_and(|saved| saved != &recorded) { return Err(invalid_restore()); }

        let epoch = AppendAuthority { epoch: WriterEpoch(successor_epoch(base.version)?) };
        let chain = rtdb_fold_core::digest::chain_link(parked.root_publish.chain, digest);
        // The restored root answers for the history the head it replaces held: the floor in force before the restore.
        let history_floor = RestorableFloor::from_head(&base).map_err(log_anomaly)?.position;
        let lane = self.require_restorable_lane_history(log, &base, Version(recorded.restore.position), history_floor).await?;
        let root = self.database.flush_writer().cut_root(epoch, at, chain, at, history_floor, lane).await?;
        let publication = self.database.flush_read().publications_under(epoch).publication();
        let options = &self.database.options;
        let archive = rtdb_unit_store::seal_archive::Archive::new(self.database.store.as_ref(), &options.domain, options.database);
        let range = archive_range(&segment, at);
        let pack = if !archive.contains(range).await? {
            let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[frame_opening])?;
            Some(archive.keep(publication.store.as_ref(), range, pack).await?)
        } else {
            None
        };
        receipt_seals::record_restore(publication.store.as_ref(), &options.domain, options.database, &retry, recorded.encode()?).await?;
        receipt_seals::record_restore_opening(
            publication.store.as_ref(), &options.domain, options.database, &sealed_restore, log.facts(),
        ).await?;
        publication.keys.publish().await?;
        if let Some(pack) = pack {
            archive.repair_pack_name(&pack, options.units.keys(), &publication.keys).await?;
            archive.publish(pack).await?;
        }
        if self.database.fork_history().recorded_restore(retry).await?.as_ref() != Some(&recorded) {
            return Err(invalid_restore());
        }
        let restored_deadlines = self.stage_restored_row_deadlines(
            log, &base, recorded.restore.position, recorded.restore.cap, recorded.restore.at,
        ).await?;
        let cut = parked_restore_cut(at, &sealed_restore.opening, recorded.marker.frame_digest)?;
        let sealed = log.seal_parked_with_row_deadlines(hot.version, root.park(keeper_chain)?, cut, restored_deadlines)
            .await.map_err(write_anomaly)?;
        self.expose_restore(log, &sealed, &recorded).await?;
        let sealed = if log.scoped_heads.is_none()
            && let Some(roots) = restored_deadlines
        {
            log.compare_row_deadline_roots(sealed, roots).await.map_err(write_anomaly)?
        } else {
            sealed
        };
        Ok((sealed, Some(recorded)))
    }

    async fn drop_parked_restore_segment(&mut self, log: &DatabaseLog, base: &Versioned<Head>) -> Result<()> {
        if let Some(checkpoint) = base.value.checkpoint()
            && let Some(segment) = log.parked_undropped(checkpoint).await.map_err(log_anomaly)?
        {
            let roots = std::sync::Arc::clone(&self.database.options.parent_roots);
            let writes = self.database.write_view();
            use rtdb_log::segment_log::{DropCoveredError, DropDisposition, segment_log_error};
            let disposition = super::cut_evidence::drop_journalled_segment(
                self.database.store.as_ref(), log, &segment, checkpoint.through, checkpoint, roots.as_ref(),
                || writes.puncture_segment_records(log, &segment, checkpoint.through, checkpoint),
            ).await.map_err(|error| match error {
                DropCoveredError::Evidence(error) => error,
                DropCoveredError::Log(error) => segment_log_error(error),
            })?;
            match disposition {
                DropDisposition::Dropped => {}
                DropDisposition::StillNeeded => return Err(log_anomaly(logkeeper_contract::Refusal::Needed {
                    through: checkpoint.through,
                })),
                DropDisposition::Pending => return Err(log_anomaly(logkeeper_contract::Refusal::Unreachable)),
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn append_stamped_head(
        &mut self, log: &DatabaseLog, base: &Versioned<Head>, working: Versioned<Head>,
        parked: Option<&rtdb_fold_persisted::durable_roots::RootRef>, scope: &RestoreScopeChange,
        cut: Version, time: Option<Timestamp>, cover: u64,
    ) -> Result<Versioned<Head>> {
        use rtdb_fold_persisted::history::custody_edep::EdepHeadRestore;

        let Head::Cold(cold_head) = &base.value else { return Err(invalid_restore()) };
        let through = cold_head.cut.through;
        let at = next(through)?;
        let cold = ColdImage::of_cold_head(&base.value).ok_or_else(invalid_restore)?.decode()?;
        let seed = parked.map_or_else(
            || rtdb_fold_core::digest::chain_seed(rtdb_fold_persisted::catalog::database_id(log.database())),
            |root| root.root_publish.chain,
        );
        let marker = EdepHeadRestore { cut, retry_digest: scope.retry_digest };
        let sections = marker.entry(cover.clone())?;
        let recovered = Self::recover_restore_frame(log, &working, at).await?;
        let gate = self.database.family_hold_gate(log.database(), scope.successor_epoch, through);
        if recovered.is_none() && working.value.segment().is_some() && let Some(gate) = gate.as_deref() {
            match rewind_ticket(gate, at).await {
                Ok(ticket) => ticket.unsent(),
                Err(error) => {
                    if let Some(registers) = &log.scoped_heads {
                        registers.cancel_fenced_empty_restore(&log.db, scope.retry_digest, at, through).await.map_err(log_anomaly)?;
                    }
                    return Err(error);
                }
            }
        }
        let mut private = None;
        let (frame, accepted) = if let Some((segment, _, frame)) = &recovered {
            let batch = log.segments.plain_batch(segment, at).await.map_err(log_anomaly)?;
            let accepted = self.database.db_log.open_frame(at, frame, segment, &batch).await
                .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
            (frame.clone(), accepted)
        } else {
            let mut entry = Entry {
                epoch: WriterEpoch(scope.successor_epoch), record: Record::Beacon, sections,
                witnessed: Vec::new(), fork: None, coordinates: Default::default(),
            };
            let birth_version = self.database.head().meta.inherited_birth_version();
            let first = self.database.prepare_birth_append(&cold, birth_version, time, parked.is_none()).await?;
            let stream = self.database.state().stream;
            self.drop_parked_restore_segment(log, base).await?;
            let seat = Self::reserve_restore_segment(log, working.version, at).await?;
            let frame_log = self.restore_frame_log(log, seat.1.segment(), entry.epoch);
            let frame = if let Some(first) = first {
                if matches!(first, rtdb_tx::log_entry::GenesisAppend::Forked { .. } | rtdb_tx::log_entry::GenesisAppend::ComposedSuccessor { .. })
                    && let Some(admission) = self.database.head().meta.inherited_birth_admission(self.database.catalogs.head_codec())?
                {
                    let mut sections = entry.sections.sections().to_vec();
                    sections.push(rtdb_value::schema::Framed::encode(&admission)?.into_untyped());
                    entry.sections = rtdb_history::Entry::new(sections)?;
                }
                frame_log.encode_genesis(at, stream, &mut entry, &first).await?
            } else {
                self.seal_restore_entry(&frame_log, at, &mut entry).await?
            };
            private = Some(seat);
            (frame.record, frame.accepted)
        };
        let (entry, charge) = self.database.db_log.decode_charged(at, &accepted)?;
        if frame.masking || entry.record != Record::Beacon || EdepHeadRestore::read(&entry.sections)? != Some((marker, cover)) {
            return Err(invalid_restore());
        }
        let stored = rtdb_fold_core::digest::stored_frame_digest(&accepted);
        let digest = rtdb_log::segment_log::commitment::frame_digest(&accepted)?;
        let state = self.database.seat.health.ready_mut().ok_or_else(rtdb_log::no_writer)?;
        state.make_resident(at, &entry).await?;
        state.apply_log(&self.database.db_log, at, entry, charge).await?;
        state.read_back(stored, digest);
        let (hot, segment, keeper_chain) = match recovered {
            Some((segment, chain, _)) => {
                self.drop_parked_restore_segment(log, base).await?;
                (working, segment, chain)
            }
            None => Self::commit_restore_frame(log, private.ok_or_else(invalid_restore)?, at, frame, gate.as_deref(), scope.retry_digest).await?,
        };
        let seal = {
            let _restore = log.scope_restore_register();
            log.segments.seal_holding(&segment, at).await.map_err(log_anomaly)?
        };
        if seal.previous_last != through || seal.last != at || seal.chain != keeper_chain
            || !seal.verifies_batch(&segment.genesis.header())
        {
            return Err(invalid_restore());
        }

        let epoch = AppendAuthority { epoch: WriterEpoch(scope.successor_epoch) };
        let chain = rtdb_fold_core::digest::chain_link(seed, digest);
        let floor = RestorableFloor::from_head(base).map_err(log_anomaly)?.position;
        let lane = self.require_restorable_lane_history(log, base, cut, floor).await?;
        let root = self.database.flush_writer().cut_root(epoch, at, chain, cold_head.cut.last_masking, floor, lane).await?;
        let publication = self.database.flush_read().publications_under(epoch).publication();
        let options = &self.database.options;
        let archive = rtdb_unit_store::seal_archive::Archive::new(self.database.store.as_ref(), &options.domain, options.database);
        let opening = rtdb_log::segment_log::commitment::StoredFrame::opening(&accepted)?;
        let range = archive_range(&segment, at);
        if !archive.contains(range).await? {
            let opening = opening.clone();
            let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[opening])?;
            let pack = archive.keep(publication.store.as_ref(), range, pack).await?;
            archive.repair_pack_name(&pack, options.units.keys(), &publication.keys).await?;
            publication.keys.publish().await?;
            archive.publish(pack).await?;
        }
        if opening.header.is_genesis() && let Some(registers) = &log.scoped_heads {
            let witness = WriterSeal { genesis: segment.genesis, seal: Some(seal) };
            let batch = rtdb_log::sealed_frame::SealedFrames::open(witness, vec![opening])?;
            let birth = SealedBirth::from_batch(batch)?;
            registers.publish_private_birth(&birth, scope.retry_digest).await.map_err(log_anomaly)?;
        }
        let recorded = RecordedHeadRestore {
            database: *log.database().as_bytes(), retry: scope.retry_digest, at: at.0,
            time_micros: time.map(|time| time.0), frame_digest: digest, publication_epoch: scope.successor_epoch,
            serving_epoch: scope.predecessor_epoch,
        };
        receipt_seals::record_restore(publication.store.as_ref(), &options.domain, options.database, &recorded.retry, recorded.encode()?).await?;
        publication.keys.publish().await?;
        let sealed = log.seal_parked(hot.version, root.park(keeper_chain)?, recorded.cut()).await.map_err(write_anomaly)?;
        self.expose_stamped_head(log, &sealed, &recorded).await?;
        Ok(sealed)
    }

    async fn expose_stamped_head(&self, log: &DatabaseLog, head: &Versioned<Head>, recorded: &RecordedHeadRestore) -> Result<()> {
        if head.value.recorded().0 != recorded.at {
            return Err(invalid_restore());
        }
        let image = ColdImage::of_cold_head(&head.value).ok_or_else(invalid_restore)?;
        rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(
            self.database.store.as_ref(), log.database(), recorded.publication_epoch, &image,
        ).await?;
        let ColdRoot::Root(root) = image.decode()? else { return Err(invalid_restore()); };
        let epoch = AppendAuthority { epoch: WriterEpoch(recorded.publication_epoch) };
        self.database.flush_read().register_parked_root(epoch, (root.root_publish.through.0, root.root_publish.root), head).await?;
        if let Some(registers) = &log.scoped_heads {
            registers.expose_stamped_head(&log.db, recorded.retry, head.version, recorded.cut()).await.map_err(log_anomaly)?;
        }
        Ok(())
    }

    async fn require_restorable_lane_history(
        &self, log: &DatabaseLog, observed: &Versioned<Head>, cap: Version, floor: u64,
    ) -> Result<Option<Version>> {
        let after = self.database.reaction_history_at(log, observed, Some(cap)).await?;
        if after.is_some_and(|after| after.0 < floor) {
            return Err(Anomaly::from_code(crate::errors::CUT_RETIRED, "The restored lane's feed history lies below the keeper floor"));
        }
        Ok(after)
    }

    async fn stage_restored_row_deadlines(
        &self, log: &DatabaseLog, base: &Versioned<Head>, position: u64, cap: Timestamp, restore_at: u64,
    ) -> Result<Option<rtdb_log::deadline::RowDeadlineRoots>> {
        use rtdb_fold_persisted::row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::{RowDeadlineHead, RowDeadlineRoots};
        use rtdb_store::register::Pool;

        let Some(objects) = self.database.options.row_deadline_store.as_ref() else { return Ok(None); };
        let RowDeadlineHead::Open(pre_roots) = log.read_row_deadline_head(base).await.map_err(log_anomaly)? else {
            return Ok(None);
        };
        let head = self.database.state().transactions.head();
        let restored_cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), position),
            system_time: cap,
        };
        let folded = rtdb_fold_persisted::persisted::folded_row_deadlines(
            head, &self.database.buffers, &self.database.options.memory, restored_cut,
        ).await?;
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.database.options.memory, &pool, Db(log.database()));
        if pre_roots == RowDeadlineRoots::default() && folded.is_empty() && !super::expiry::has_expiry_indexes(head, restored_cut) {
            return Ok(None);
        }
        let witnessed_upper = rtdb_log::KeeperTime::new(log).witness().await?.upper();
        let (next, _) = index.stage_rewind(pre_roots, folded, restored_cut, restore_at, witnessed_upper).await?;
        let next = self.database.seed_automatic_expiry(head, &index, next, restored_cut, restore_at).await?;
        Ok(Some(next))
    }

    async fn reconcile_awake_row_deadlines(
        &mut self, log: &DatabaseLog, position: u64, cap: Timestamp, restore_at: u64, witnessed_upper: Timestamp,
    ) -> Result<()> {
        use rtdb_fold_persisted::row_deadlines::{RowDeadlineIndex, armed_timers, pending_timers};
        use rtdb_log::deadline::{RowDeadlineHead, RowDeadlineRoots};
        use rtdb_store::register::Pool;

        let Some(objects) = self.database.options.row_deadline_store.as_ref() else { return Ok(()); };
        let head = self.database.state().transactions.head();
        let restored_cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), position),
            system_time: cap,
        };
        let folded = rtdb_fold_persisted::persisted::folded_row_deadlines(
            head, &self.database.buffers, &self.database.options.memory, restored_cut,
        ).await?;
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.database.options.memory, &pool, Db(log.database()));
        let mut observed = log.head().await.map_err(log_anomaly)?;
        let mut settled = None;
        for _ in 0..8 {
            let pre_roots = match log.read_row_deadline_head(&observed).await.map_err(log_anomaly)? {
                RowDeadlineHead::Open(roots) => roots,
                _ => return Ok(()),
            };
            if pre_roots == RowDeadlineRoots::default() && folded.is_empty() && !super::expiry::has_expiry_indexes(head, restored_cut) {
                self.database.observe_automatic_expiry(None);
                return Ok(());
            }
            let (next, reconciled) = index.stage_rewind(
                pre_roots, folded.clone(), restored_cut, restore_at, witnessed_upper,
            ).await?;
            let next = self.database.seed_automatic_expiry(head, &index, next, restored_cut, restore_at).await?;
            if next == pre_roots {
                settled = Some((next, reconciled));
                break;
            }
            match log.compare_row_deadline_roots(observed, next).await {
                Ok(_) => {
                    settled = Some((next, reconciled));
                    break;
                }
                Err(logkeeper_contract::WriteError::Definite(Refusal::HeadMoved { current })) => observed = *current,
                Err(error) => return Err(write_anomaly(error)),
            }
        }
        let (roots, reconciled) = settled.ok_or_else(|| log_anomaly(Refusal::Busy))?;
        let next = index.next_automatic_expiry(roots).await?;
        self.database.observe_automatic_expiry(next);
        if let Some(reporter) = &self.database.options.due_reporter {
            let armed: Vec<crate::due::RowDeadlineDue> = armed_timers(&reconciled).iter().map(crate::due::RowDeadlineDue::from).collect();
            let fired: Vec<crate::due::RowDeadlineDue> = pending_timers(&reconciled).iter().map(crate::due::RowDeadlineDue::from).collect();
            reporter.reconcile_row_deadlines(self.database.options.database, &armed, &fired).await?;
        }
        self.database.arm_recovered_reaction_conversions(log).await?;
        Ok(())
    }

    async fn open_restore_base(&mut self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Option<rtdb_fold_persisted::durable_roots::RootRef>> {
        checked_head(log, &head.value)?;
        let image = ColdImage::of_cold_head(&head.value)
            .ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_AWAKE, "The restore needs a parked head"))?;
        let cold = image.decode()?;
        let parked = if let ColdRoot::Root(root) = &cold {
            let registered = RegisteredRetainedRoot::require(
                self.database.store.as_ref(), log.database(), Lsn(root.root_publish.through.0), root.root_publish.root,
            ).await?;
            Some(self.install_registered_root(registered, &image).await?)
        } else {
            self.install_cold(&cold).await?;
            None
        };
        // SHARD-v2 R60 P1 §8: a parked database merged every owner back into home (a database of shards parks only through its merges),
        // so its root restores as a database of one shard's, its masks admitted. A root still placing owners other than home holds
        // their rows only in the roots it lists, and a restore in place rewinds every owner: its runtime runs it, awake.
        let head = self.database.state().transactions.head();
        if self.database.options.database_runtimes.retained_forks(head)?.is_some_and(|runtime| runtime.places_owners(head)) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE,
                "The parked root still places owners other than home; seat the database and restore it awake, through its shard runtime"));
        }
        let database = &mut self.database;
        let Some(parked) = parked else { return Ok(None); };
        database.options.parent_roots.remember(log.db.clone(), &head.value, log.verifier.as_ref());
        rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(database.store.as_ref(), log.database(), head.version.0, &image).await?;
        Ok(Some(parked))
    }

    async fn recover_restore_frame(
        log: &DatabaseLog, working: &Versioned<Head>, at: Lsn,
    ) -> Result<Option<(SegmentRef, [u8; 32], logkeeper_contract::Record)>> {
        let Some(segment) = working.value.segment() else { return Ok(None) };
        if segment.genesis.base != at { return Err(invalid_restore()); }
        let (end, chain) = fenced_end(log.verifier.as_ref(), &segment,
            log.maintenance.fence(&segment).await.map_err(write_anomaly)?)?;
        if end.0.checked_add(1) == Some(at.0) { return Ok(None); }
        if end != at { return Err(invalid_restore()); }
        let page = log.segments.read(&segment, at, 1).await.map_err(log_anomaly)?;
        let mut records = page.records.into_iter();
        match (records.next(), records.next()) {
            (Some((found, frame)), None) if found == at => Ok(Some((segment, chain, frame))),
            _ => Err(invalid_restore()),
        }
    }

    /// The singleton header binds the private segment reserved for this restore.
    fn restore_frame_log(&self, log: &DatabaseLog, segment: &SegmentRef, epoch: WriterEpoch) -> rtdb_log::segment_log::SegmentLog {
        let monotonic = self.database.monotonic();
        self.database.db_log.seated(rtdb_log::segment_log::SeatedLog {
            log: log.clone(),
            writer: std::sync::Arc::new(rtdb_log::seat::Seat::reading(segment.clone(), Vec::new(), move || monotonic.now().into_std())),
            epoch,
            witnessed: Default::default(),
        })
    }

    async fn seal_restore_entry(
        &self, log: &rtdb_log::segment_log::SegmentLog, at: Lsn, entry: &mut Entry<Record>,
    ) -> Result<rtdb_log::segment_log::PreparedFrame> {
        let state = self.database.state();
        let stream = state.stream;
        match self.database.options.database_runtimes.appender(&state.transactions.head().meta) {
            Some(appender) => {
                let segment = log.seat().ok_or_else(rtdb_log::no_writer)?.segment().id;
                appender.append(log, segment, at, stream, entry).await
            }
            None => log.encode(at, stream, entry).await,
        }
    }

    async fn reserve_restore_segment(
        log: &DatabaseLog, working: HeadVersion, at: Lsn,
    ) -> Result<(Versioned<Head>, Box<dyn logkeeper_contract::Writer>)> {
        let Sealed::Hot { head, writer } = log.seal(working, Next::Hot { checkpoint: None, last_allowed: None })
            .await.map_err(write_anomaly)? else { return Err(invalid_restore()) };
        if writer.segment().genesis.base != at { return Err(invalid_restore()); }
        Ok((head, writer))
    }

    async fn commit_restore_frame(
        log: &DatabaseLog, (head, writer): (Versioned<Head>, Box<dyn logkeeper_contract::Writer>),
        at: Lsn, frame: logkeeper_contract::Record,
        hold_gate: Option<&rtdb_unit_store::crypt::lineage::hold_fence::HoldGate>, retry: [u8; 32],
    ) -> Result<(Versioned<Head>, SegmentRef, [u8; 32])> {
        let segment = writer.segment().clone();
        // A parked predecessor alone cannot settle a rewind that has already started: the gate is checked on the new
        // stand, after the seal (§2.10-H.19 G11 step 1). A refused rewind leaves its segment fenced empty, and the register
        // returns to its base (step 4).
        let ticket = match hold_gate {
            Some(gate) => match rewind_ticket(gate, at).await {
                Ok(ticket) => Some(ticket),
                Err(error) => {
                    let (end, _) = fenced_end(log.verifier.as_ref(), &segment,
                        log.maintenance.fence(&segment).await.map_err(write_anomaly)?)?;
                    if let Some(registers) = &log.scoped_heads {
                        registers.cancel_fenced_empty_restore(&log.db, retry, at, end).await.map_err(log_anomaly)?;
                    }
                    return Err(error);
                }
            },
            None => None,
        };
        let pending = writer.send(at, vec![frame]).map_err(write_anomaly)?;
        let appended = pending.await.map_err(write_anomaly)?;
        drop(ticket);
        let (end, chain) = fenced_end(log.verifier.as_ref(), &segment,
            log.maintenance.fence(&segment).await.map_err(write_anomaly)?)?;
        if appended.end != at || end != at || appended.chain != chain { return Err(invalid_restore()); }
        Ok((head, segment, chain))
    }

    async fn expose_restore(&self, log: &DatabaseLog, head: &Versioned<Head>, recorded: &RecordedRestore) -> Result<()> {
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        let last_restore = SealedRestore::decode(&recorded.sealed_restore, log.facts()).map_err(restore_proof_error)?;
        let evidence = parked_restore_cut(head.value.recorded(), &last_restore.opening, recorded.marker.frame_digest)?;
        rtdb_unit_store::held_answers::HeldAnswers::new(std::sync::Arc::clone(&self.database.store), self.database.options.database)
            .retire_before(recorded.restore.at).await?;
        let image = ColdImage::of_cold_head(&head.value).ok_or_else(invalid_restore)?;
        rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(self.database.store.as_ref(), log.database(), scope.successor_epoch, &image).await?;
        let ColdRoot::Root(root) = image.decode()? else { return Err(invalid_restore()); };
        let epoch = AppendAuthority { epoch: WriterEpoch(scope.successor_epoch) };
        self.database.flush_read().register_parked_root(epoch, (root.root_publish.through.0, root.root_publish.root), head).await?;
        if let Some(registers) = &log.scoped_heads {
            registers.expose_restore(&log.db, scope.retry_digest, head.version, evidence, &last_restore, &recorded.encode()?)
                .await?;
        }
        Ok(())
    }

    /// Installs this database's newest registered publication or its birth root as the head a
    /// read of a parked database answers from. A database opened without a seat holds an empty head until then.
    pub async fn load_newest_root(&mut self) -> Result<()> {
        self.database.require_locally_clear()?;
        let Some(registered) = RegisteredRetainedRoot::newest_published(
            self.database.store.as_ref(), self.database.options.database,
        ).await? else { return self.load_birth_root().await; };
        let (image, _) = registered.image(self.database.store.as_ref()).await?;
        self.install_registered_root(registered, &image).await?;
        Ok(())
    }

    /// [`Forks::load_newest_root`] for the birth root this database was created with.
    pub async fn load_birth_root(&mut self) -> Result<()> {
        self.database.require_locally_clear()?;
        let image = rtdb_fold_persisted::durable_roots::birth_object(self.database.store.as_ref(), self.database.options.database).await?
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_ROOT, "The database has no registered birth root"))?;
        let birth = image.decode()?;
        if matches!(birth, ColdRoot::Root(_)) {
            return Err(invalid_restore());
        }
        self.install_cold(&birth).await
    }

    async fn install_registered_root(
        &mut self, registered: RegisteredRetainedRoot, image: &ColdImage,
    ) -> Result<rtdb_fold_persisted::durable_roots::RootRef> {
        let root = registered.bind(image)?;
        self.install_cold(&ColdRoot::Root(root.clone())).await?;
        Ok(root)
    }

    async fn install_cold(&mut self, cold: &ColdRoot) -> Result<()> {
        let state = Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, cold).await?;
        self.database.install_committed(state);
        Ok(())
    }
}

const RESTORE_RECEIPT_FORMAT: &[u8] = b"RTDB-RESTORED\x04";

const STAMPED_HEAD_FORMAT: &[u8] = b"RTDB-STAMPED-HEAD\x01";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedHeadRestore {
    database: [u8; 16],
    retry: [u8; 32],
    pub at: u64,
    time_micros: Option<i64>,
    frame_digest: [u8; 32],
    publication_epoch: u64,
    pub serving_epoch: u64,
}

impl RecordedHeadRestore {
    fn encode(&self) -> Result<bytes::Bytes> {
        let mut bytes = STAMPED_HEAD_FORMAT.to_vec();
        ciborium::into_writer(self, &mut bytes).map_err(|_| invalid_restore())?;
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8], database: Uuid, retry: [u8; 32]) -> Result<Option<Self>> {
        let Some(mut input) = bytes.strip_prefix(STAMPED_HEAD_FORMAT) else { return Ok(None) };
        let receipt: Self = ciborium::from_reader(&mut input).map_err(|_| invalid_restore())?;
        if !input.is_empty() || receipt.database != *database.as_bytes() || receipt.retry != retry {
            return Err(invalid_restore());
        }
        Ok(Some(receipt))
    }

    fn cut(&self) -> RecordedCut {
        RecordedCut::parked(self.time_micros, self.frame_digest)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedRestore {
    pub restore: Restore,
    pub marker: RestoredCutSeal,
    pub sealed_restore: Vec<u8>,
}

impl RecordedRestore {
    fn encode(&self) -> Result<bytes::Bytes> {
        let mut bytes = RESTORE_RECEIPT_FORMAT.to_vec();
        ciborium::into_writer(self, &mut bytes).map_err(|_| invalid_restore())?;
        Ok(bytes.into())
    }

    pub fn from_feed(
        bytes: &[u8], db: &logkeeper_contract::DbRef, epoch: u64, at: Lsn, chain: [u8; 32], frame_digest: [u8; 32],
        facts: &dyn rtdb_history::frame_facts::FrameFacts,
    ) -> Result<WriterSeal> {
        let body = bytes.strip_prefix(RESTORE_RECEIPT_FORMAT).ok_or_else(invalid_restore)?;
        let recorded: Self = ciborium::from_reader(body).map_err(|_| invalid_restore())?;
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        let seal = WriterSeal::decode(&recorded.marker.sealed).ok_or_else(invalid_restore)?;
        let database = rtdb_log::log_address::database(db);
        Self::decode(bytes, database, scope.retry_digest, facts)?;
        if seal.genesis.db != *db || scope.cell != db.cell.as_str() || scope.pool != db.pool.name.as_str()
            || scope.successor_epoch != epoch || recorded.marker.frame_digest != frame_digest
            || !seal.seal.is_some_and(|seal| seal.last == at && seal.chain == chain)
        {
            return Err(invalid_restore());
        }
        Ok(seal)
    }

    fn decode(bytes: &[u8], database: Uuid, retry: [u8; 32], facts: &dyn rtdb_history::frame_facts::FrameFacts) -> Result<Self> {
        let bytes = bytes.strip_prefix(RESTORE_RECEIPT_FORMAT).ok_or_else(invalid_restore)?;
        let mut input = bytes;
        let recorded: Self = ciborium::from_reader(&mut input).map_err(|_| invalid_restore())?;
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        let seal = WriterSeal::decode(&recorded.marker.sealed).ok_or_else(invalid_restore)?;
        let sealed_restore = rtdb_log::sealed_frame::SealedRestore::decode(&recorded.sealed_restore, facts).map_err(restore_proof_error)?;
        let at = sealed_restore.marker_position();
        let expected_cap_time = (recorded.restore.position > 0).then_some(scope.cut_time_micros).flatten();
        if !input.is_empty() || scope.database != database.into_bytes() || scope.retry_digest != retry
            || rtdb_log::log_address::database(&seal.genesis.db) != database || seal.genesis.base != at
            || next(Lsn(recorded.restore.through)).map_err(|_| invalid_restore())? != at
            || !seal.seal.is_some_and(|batch| batch.last == at && batch.span_valid(at) && batch.verifies_batch(&seal.genesis.header()))
            || sealed_restore.sealed != seal
            || sealed_restore.marker_version().0 != recorded.restore.at
            || sealed_restore.cap_position().0 != recorded.restore.position
            || sealed_restore.cap_time_micros() != expected_cap_time
            || sealed_restore.previous_marker().map(|version| version.0) != recorded.restore.previous_marker
        {
            return Err(invalid_restore());
        }
        let proof = scope.proof.as_ref().ok_or_else(invalid_restore)?;
        rtdb_tx::restore_proof::authenticates_restore(
            proof, scope.database, Version(recorded.restore.position), scope.cut_time_micros, facts,
        ).map_err(restore_proof_error)?;
        Ok(recorded)
    }
}

fn successor_epoch(version: HeadVersion) -> Result<u64> {
    version.0.checked_add(1).ok_or_else(invalid_restore)
}

fn head_moved() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_HEAD_MOVED, "The head moved since the restore read it; retry")
}

fn restore_proof_error(error: Anomaly) -> Anomaly {
    if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED { error } else { invalid_restore() }
}

fn invalid_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_EVIDENCE, "The restore's head, record or receipt disagrees with its scope")
}

fn parked_restore_cut(parked: Lsn, opening: &RestoredRecordOpening, frame_digest: [u8; 32]) -> Result<RecordedCut> {
    if parked != opening.fields.marker_position {
        return Err(invalid_restore());
    }
    Ok(RecordedCut::parked(opening.fields.cap_time_micros, frame_digest))
}

#[cfg(test)]
#[test]
fn a_parked_restore_uses_the_signed_marker_lsn_and_cap_time_on_an_offset_stream() {
    use rtdb_history::frame_header::RestoredControlFields;
    use rtdb_value::coord::Version;

    let mut opening = RestoredRecordOpening {
        fields: RestoredControlFields {
            marker_position: Lsn(8), marker_version: Version(48), cap_position: Version(42),
            cap_time_micros: Some(20), previous_marker: None, restore_time_micros: Some(100),
        },
        salt: [0; 32],
    };
    let digest = [1; 32];
    assert_eq!(parked_restore_cut(Lsn(8), &opening, digest).unwrap(), RecordedCut::parked(Some(20), digest));
    assert_eq!(parked_restore_cut(Lsn(48), &opening, digest).unwrap_err().code, crate::errors::RESTORE_EVIDENCE);
    opening.fields.cap_position = Version(0);
    opening.fields.cap_time_micros = None;
    assert_eq!(parked_restore_cut(Lsn(8), &opening, digest).unwrap(), RecordedCut::parked(None, digest));
}

fn restore_seal(frame_digest: [u8; 32], witness: WriterSeal) -> Result<RestoredCutSeal> {
    let sealed = witness.bytes().ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_CUT_SEAL, "The surviving cut's Exact seal is missing"))?;
    Ok(RestoredCutSeal { frame_digest, sealed })
}

pub const BIRTH_EVIDENCE_MISSING: &str = "rtdb/birth-evidence-missing";

pub(super) fn birth_evidence_missing() -> Anomaly {
    Anomaly::from_code(
        crate::errors::BIRTH_EVIDENCE_MISSING,
        "The forked database's signed birth evidence is missing",
    )
}

impl ForkHistory<'_> {
    pub(super) async fn restore_floor(&self, log: &DatabaseLog, observed: &HeadObservation) -> Result<(RestorableFloor, Option<RestoreCutProof>)> {
        let floor = RestorableFloor::from_head(&observed.head).map_err(log_anomaly)?;
        if floor.position > 0 { return Ok((floor, None)); }
        let meta = &self.database.state().transactions.head().meta;
        let root_lsn = meta.birth_root_lsn().map(|root| Lsn(root.0));
        if let Some(predecessor) = meta.succeeds_loss() {
            let floor = self.loss_floor(log, observed, predecessor, root_lsn.unwrap_or(Lsn(0))).await?;
            return Ok((floor, Some(RestoreCutProof::DeclaredLoss)));
        }
        let Some(root_lsn) = root_lsn else { return Ok((floor, None)); };
        if log.scoped_heads.is_none() && self.unwoken_birth(observed, root_lsn) {
            let version = meta.inherited_birth_version().ok_or_else(invalid_restore)?;
            return self.unwoken_fork_floor(version).await;
        }
        let birth = self.fork_birth_proof(log, observed, root_lsn).await?;
        let fork = birth.forked(log.facts())?.ok_or_else(invalid_restore)?;
        let cut = fork.branch().ok_or_else(invalid_restore)?;
        if fork.child().0 != log.database().into_bytes() || meta.inherited_birth_version() != Some(cut.cut.basis.version()) {
            return Err(invalid_restore());
        }
        let floor = RestorableFloor { position: cut.cut.basis.version.0, time_micros: cut.time_micros() };
        Ok((floor, Some(RestoreCutProof::ForkBirth(birth.encode()?))))
    }

    fn unwoken_birth(&self, observed: &HeadObservation, root_lsn: Lsn) -> bool {
        let state = self.database.state();
        matches!(
            observed.head.value,
            Head::Cold(logkeeper_contract::ColdImage {
                basis: logkeeper_contract::RootBasis::Fork { .. }
                    | logkeeper_contract::RootBasis::Lost { .. }
                    | logkeeper_contract::RootBasis::Empty,
                ..
            })
        ) && observed.head.value.recorded() == root_lsn && state.head == root_lsn
    }

    async fn unwoken_fork_floor(&self, version: Version) -> Result<(RestorableFloor, Option<RestoreCutProof>)> {
        use rtdb_fold_persisted::durable_roots::{ForkCut, birth_object};
        let birth = birth_object(self.database.store.as_ref(), self.database.options.database).await?
            .ok_or_else(invalid_restore)?;
        let ColdRoot::Fork(fork) = birth.decode()? else { return Err(invalid_restore()); };
        let time_micros = match (fork.cut, &fork.filtered) {
            (_, Some(selection)) => Some(selection.time.0),
            (ForkCut::Exact { time, .. } | ForkCut::AsOf(time), None) => Some(time.0),
            (ForkCut::Head, None) => None,
            (ForkCut::DeclaredLoss { .. }, None) => return Err(invalid_restore()),
        };
        Ok((RestorableFloor { position: version.0, time_micros }, None))
    }

    async fn loss_floor(&self, log: &DatabaseLog, observed: &HeadObservation, predecessor: [u8; 16], root_lsn: Lsn) -> Result<RestorableFloor> {
        let birth = self.fork_birth_proof(log, observed, root_lsn).await?;
        let fork = birth.forked(log.facts())?.ok_or_else(invalid_restore)?;
        let rtdb_history::lineage::ForkOrigin::SucceedsLoss { lost, start } = fork.origin() else {
            return Err(invalid_restore());
        };
        if fork.child().0 != log.database().into_bytes() || lost.0 != predecessor {
            return Err(invalid_restore());
        }
        Ok(match start {
            rtdb_history::lineage::LossStart::Empty => RestorableFloor::default(),
            rtdb_history::lineage::LossStart::At(point) => {
                let inherited = self.database.state().transactions.head().meta.inherited_birth_version();
                if inherited != Some(point.cut.basis.version()) {
                    return Err(invalid_restore());
                }
                RestorableFloor { position: point.cut.basis.version.0, time_micros: point.time_micros() }
            }
        })
    }

    async fn fork_birth_proof(&self, log: &DatabaseLog, observed: &HeadObservation, root_lsn: Lsn) -> Result<SealedBirth> {
        let birth = observed.fork_birth(&log.db).map_err(log_anomaly)?;
        if let Some(birth) = birth {
            return Ok(birth);
        }
        if log.scoped_heads.is_some() {
            return Err(birth_evidence_missing());
        }
        use rtdb_unit_store::seal_archive::Archive;
        let options = &self.database.options;
        if let Some((frame, witness)) = Archive::new(self.database.store.as_ref(), &options.domain, options.database).birth().await? {
            let birth = SealedBirth { witness, frame, parent_certificate: None };
            birth.verify()?;
            return Ok(birth);
        }
        // The first child frame follows the predecessor root's physical position.
        let at = next(root_lsn)?;
        if at > self.database.state().head {
            return Err(birth_evidence_missing());
        }
        let segment = log.segment_holding_from(&observed.head.value, at).await.map_err(log_anomaly)?
            .ok_or_else(birth_evidence_missing)?;
        SealedBirth::from_batch(log.frame_batch(&segment, at).await?)
    }

    /// Resolves an administrative TIME to the last surviving batch visible at that time.
    pub async fn resolve_restore_time(&self, log: &DatabaseLog, time: Timestamp) -> Result<TerminalCut> {
        let observed = log.observe_head().await.map_err(log_anomaly)?;
        let (floor, inherited) = self.restore_floor(log, &observed).await?;
        let head = self.database.state().transactions.head();
        let inherited_cut = (inherited.is_some() && floor.time_micros == Some(time.0))
            .then_some(TerminalCut { position: floor.position, time_micros: floor.time_micros })
            .filter(|cut| head.meta.check_retained_version(rtdb_value::coord::Version(cut.position)).is_ok());
        let range = self.restorable_range().await?;
        if time < range.from {
            return inherited_cut.ok_or_else(|| rtdb_fold_persisted::persisted::history::before_history(range.from));
        }
        let position = rtdb_fold_persisted::persisted::batch_at(head, &self.database.buffers, time).await?;
        let position = self.surviving_position(position.0);
        if let Some(inherited_cut) = inherited_cut.filter(|cut| position <= cut.position) {
            return Ok(inherited_cut);
        }
        head.meta.check_retained_version(rtdb_value::coord::Version(position))?;
        Ok(TerminalCut { position, time_micros: self.restore_cap_time(Version(position)).await?.map(|time| time.0) })
    }

    fn surviving_position(&self, position: u64) -> u64 {
        self.database.state().transactions.head().meta.restores().iter().rev().fold(position, |position, restore| {
            if restore.position < position && position <= restore.at { restore.position } else { position }
        })
    }

    fn unwoken_version(&self) -> Option<Version> {
        let state = self.database.state();
        let meta = &state.transactions.head().meta;
        let root_lsn = meta.birth_root_lsn()?;
        if state.head != Lsn(root_lsn.0) { return None; }
        meta.inherited_birth_version()
    }

    pub fn at_restore_head(&self, version: Version) -> bool {
        let head = self.database.state().transactions.head();
        let current = self.unwoken_version().unwrap_or_else(|| Version(self.surviving_position(head.cut().basis.position())));
        version >= current
    }

    pub async fn exact_restore_cut(&self, log: &DatabaseLog, to: TerminalCut) -> Result<(Option<Timestamp>, Option<RestoreCutProof>)> {
        let state = self.database.state();
        let head = state.transactions.head();
        let target = Version(to.position);
        let position = target.0;
        let restores = head.meta.restores();
        let frontier = if let Some(inherited) = self.unwoken_version() {
            inherited
        } else {
            head.cut().basis.version().max(state.stream.version(state.head)?)
        };
        if target > frontier {
            return Err(unsealable_restore_cut());
        }
        head.meta.check_retained_version(target)?;
        let observed = log.observe_head().await.map_err(log_anomaly)?;
        let (floor, inherited) = self.restore_floor(log, &observed).await?;
        if position < floor.position || restores.iter().any(|restore| restore.position < position && position < restore.at) {
            return Err(retired_restore_cut());
        }
        rtdb_fold_persisted::ledger::retirement::require_lineage_basis(
            self.database.store.as_ref(), &self.database.options.domain, self.database.options.database, position,
        ).await?;
        let at_birth = head.meta.inherited_birth_version().is_some_and(|inherited| target <= inherited);
        let at_inherited_floor = position == floor.position && (at_birth || inherited.is_some());
        let time = if at_inherited_floor && (inherited.is_some() || floor.time_micros.is_some()) {
            floor.time_micros.map(Timestamp)
        } else {
            self.restore_cap_time(target).await?
        };
        if to.time_micros.is_some_and(|asked| time != Some(Timestamp(asked))) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_CUT, "The restore cut's time disagrees with its recorded time"));
        }
        let proof = if let Some(proof) = inherited.filter(|_| at_inherited_floor) {
            Some(proof)
        } else if position == 0 && !at_birth {
            Some(RestoreCutProof::Genesis)
        } else if at_inherited_floor && self.at_restore_head(target) {
            None
        } else if at_birth && !at_inherited_floor {
            return Err(unsealable_restore_cut());
        } else if at_birth {
            return Err(missing_restore_evidence());
        } else {
            let view = self.database.write_view();
            let facts = self.database.db_log.facts();
            let evidence = if self.database.db_log.seat().is_none()
                && self.database.options.database_runtimes.agreement(&head.meta).is_some()
            {
                rtdb_log::sealed_frame::find_line_frame(log.database().into(), target, Lsn(1), state.head, facts, |at| {
                    let view = &view;
                    async move {
                        match view.cut_evidence(at, Some(log)).await {
                            Err(error) if error.code == crate::errors::CUT_UNSEALABLE => Ok(None),
                            result => result,
                        }
                    }
                }).await?
            } else {
                view.cut_evidence(view.cut_lsn(target)?, Some(log)).await?
            }.ok_or_else(|| Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The committed restore cut's seal is pending"))?;
            if evidence.line(facts)?.version != target {
                return Err(invalid_restore());
            }
            Some(RestoreCutProof::Exact(ExactRestoreCut {
                frame: evidence.frame.encode()?,
                seal: restore_seal(evidence.digest(), evidence.witness)?,
            }))
        };
        Ok((time, proof))
    }

    pub async fn recorded_restore(&self, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        let options = &self.database.options;
        receipt_seals::restore(self.database.store.as_ref(), &options.domain, options.database, &retry).await?
            .filter(|bytes| !bytes.starts_with(STAMPED_HEAD_FORMAT))
            .map(|bytes| RecordedRestore::decode(&bytes, options.database, retry, self.database.db_log.facts())).transpose()
    }

    pub async fn recorded_stamped_head(&self, retry: [u8; 32]) -> Result<Option<RecordedHeadRestore>> {
        let options = &self.database.options;
        match receipt_seals::restore(self.database.store.as_ref(), &options.domain, options.database, &retry).await? {
            Some(bytes) => RecordedHeadRestore::decode(&bytes, options.database, retry),
            None => Ok(None),
        }
    }

    pub async fn visible_stamped_head(&self, log: &DatabaseLog, retry: [u8; 32]) -> Result<Option<RecordedHeadRestore>> {
        let Some(receipt) = self.recorded_stamped_head(retry).await? else { return Ok(None) };
        let observed = log.observe_head().await.map_err(log_anomaly)?;
        Ok((observed.head.value.recorded().0 >= receipt.at).then_some(receipt))
    }

    /// The cut time published with a parked head and checked by terminal sealing.
    /// At a scoped restore marker it is the reported cut time, if the cut had one.
    /// Elsewhere it is the latest batch time through the cut, if any.
    pub async fn restore_cap_time(&self, version: Version) -> Result<Option<Timestamp>> {
        if let Some(restore) = self.database.state().transactions.head().meta.restores().iter().find(|restore| restore.at == version.0) {
            return Ok(rtdb_history::lineage::restore::restore_cap_time_micros(restore.cap.0, restore.scope_change.as_ref()).map(Timestamp));
        }
        rtdb_fold_persisted::persisted::recorded_time(self.database.state().transactions.head(), &self.database.buffers, version).await
    }

    /// The head's last restore, from its fold.
    pub fn last_restored(&self) -> Option<Restored> {
        let meta = &self.database.state().transactions.head().meta;
        meta.restores().last().map(|restore| Restored {
            cap: restore.cap, at: restore.through, root: restore.root,
            kept: restore.kept.and_then(|child| Some(KeptFork { child: rtdb_value::coord::DatabaseId(child), name: meta.kept_name(&child)?.to_owned() })),
        })
    }
}

fn unsealable_restore_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The restore cut identifies no committed frame")
}

fn missing_restore_evidence() -> Anomaly {
    Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The restore cut's evidence is unavailable")
}

fn retired_restore_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_RETIRED, "The restore cut is outside the surviving history")
}

fn unrooted_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_UNROOTED, "A rewind needs a published root")
}

/// The database a restore of `database` keeps its undone head at `at` in under `name`: every restore undoes a head
/// above the last one's record, so two restores keeping one name never derive one database.
/// The fork of `database`, whose fold is `meta`, that keeps the head a restore undoes, pinned at root position `at`, under `name`
/// (SHARD-v2 R60 §4 at N > 1, as at N = 1): its database is derived from `database`, `name` and `at`. Refuses `rtdb/name-taken`
/// when an earlier restore's kept fork holds the name and is still pinned here.
pub fn kept_fork_at(meta: &rtdb_fold_persisted::history::DbHead, database: Uuid, name: String, at: u64) -> Result<KeptFork> {
    let taken = meta.restores().iter().filter_map(|restore| restore.kept)
        .any(|child| meta.kept_name(&child) == Some(name.as_str()) && meta.fork_pin(&child).is_some());
    if taken {
        return Err(Anomaly::from_code(crate::errors::NAME_TAKEN,
            "An earlier restore's kept fork still holds this name"));
    }
    Ok(KeptFork { child: rtdb_value::coord::DatabaseId(kept_id(database, &name, at).into_bytes()), name })
}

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

/// A head flushed into a registered root and the system time below it that a restore goes back to.
struct FlushedPoint {
    head: rtdb_fold_persisted::head::HeadState,
    registered: RegisteredRetainedRoot,
    cap: Timestamp,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_receipt_refuses_format_v2_without_predecessor_marker() {
        let legacy = b"RTDB-RESTORED\x02\xa0";
        assert_eq!(RecordedRestore::decode(legacy, Uuid::from_u128(1), [2; 32], &rtdb_history::frame_facts::AlignedFacts).unwrap_err().code.name, "rtdb/restore-evidence");
    }

    #[test]
    fn restore_receipt_refuses_format_v3_without_sealed_restore_opening() {
        let legacy = b"RTDB-RESTORED\x03\xa0";
        assert_eq!(RecordedRestore::decode(legacy, Uuid::from_u128(1), [2; 32], &rtdb_history::frame_facts::AlignedFacts).unwrap_err().code.name, "rtdb/restore-evidence");
    }
}

/// A rewind's frame, a G3 restore record: it touches every unit (§2.10-H.1.1).
struct Rewind;

impl rtdb_unit_store::crypt::lineage::hold_fence::FrameClass for Rewind {
    fn gated(&self) -> Result<Option<rtdb_unit_store::crypt::lineage::hold_fence::GatedFrame>> {
        Ok(Some(rtdb_unit_store::crypt::lineage::hold_fence::GatedFrame::Restore))
    }
}

/// The gate ticket of a rewind sent at `at`: refused `ErasureFenced` while any instance applies to this member.
async fn rewind_ticket(
    gate: &rtdb_unit_store::crypt::lineage::hold_fence::HoldGate, at: Lsn,
) -> Result<rtdb_unit_store::crypt::lineage::hold_fence::GateTicket> {
    use rtdb_unit_store::crypt::lineage::hold_fence::{GateCheck, HoldGate};
    match gate.check(&HoldGate::classify([Rewind])?, |_, _| None, at).await? {
        GateCheck::Admitted(ticket) => Ok(ticket),
        GateCheck::Exempt => unreachable!("a rewind is a gated restore record"),
    }
}
