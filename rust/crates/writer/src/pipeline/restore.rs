//! Restoring a database in place (SPEC §5.9).
//!
//! A restore is an operation on the same database id: its log, its vault and its descendants go on, and the
//! history after the restore's time reads as never written from the `Restored` record on.
//! A restore cannot be undone. The control plane keeps the undone head by forking it before the restore.

use std::sync::Arc;

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot};
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use rtdb_log::{checked_head, log_anomaly, restorable_floor::RestorableFloor, write_anomaly};
use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_fold_persisted::history::Restore;
use rtdb_reclaim_ledger::receipt_seals;
use rtdb_history::frame_header::RestoredRecordOpening;
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_history::lineage::restore::{ExactRestoreCut, RestoreCutProof, RestoreScopeChange, RestoredCutSeal};
use rtdb_fold_persisted::persisted::{BasisHead, BasisRequest, open_basis, surviving_data_time};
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
use rtdb_log::scoped_head::{HeadObservation, RecordedCut, RestoreDebt, restore_debt};
use rtdb_reclaim_ledger::collection::ParkAdmission;
use super::cut_evidence::{HomeFrameLookup, archive_range};
use rtdb_tx::log_entry::{DecodedEntry, RecordLog};

use rtdb_tx::replay::Committed;

/// What [`Forks::restore_to`] did: the time the database now reads as of, the root published through `at`
/// that the restore started from, whose top-page digest is `root`. A restore at the head's own time changes nothing and
/// reports that time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub cap: Timestamp,
    pub at: u64,
    pub root: [u8; 32],
}

/// Keep the evidence for a retry through every early refusal. Once a
/// segment has been installed, only its own empty fence can release it.
enum RestoreAttempt<'a> {
    Unscoped,
    Claimed(&'a rtdb_log::scoped_head::RestoreClaim<'a>),
    Fenced(rtdb_log::RestoreFence<'a>),
}

impl RestoreAttempt<'_> {
    /// Whether no restore record is committed in the private segment.
    fn uncommitted(&self) -> bool {
        match self {
            Self::Unscoped | Self::Claimed(_) => true,
            Self::Fenced(fence) => fence.is_empty(),
        }
    }

    async fn decline(&self) -> Result<()> {
        match self {
            Self::Unscoped => Ok(()),
            Self::Claimed(claim) => claim.cancel_unstarted().await,
            Self::Fenced(fence) if fence.is_empty() => fence.cancel_empty().await,
            Self::Fenced(_) => Err(Refusal::Busy),
        }.map_err(log_anomaly)
    }
}

impl super::WriterCore {
    /// Finishes what the newest restore and the last floor raise of this log owe outside it, when the writer that appended
    /// them stopped, or failed, first. Every part may run again.
    pub(super) async fn settle_last_restore(&self, writer_epoch: AppendAuthority) -> Result<()> {
        self.publish_owed_restore(writer_epoch).await?;
        self.end_unreadable_answers().await
    }

    /// Publishes the newest restore the head does not name. The next restore names this one, so without it the head admits
    /// no later restore either.
    async fn publish_owed_restore(&self, writer_epoch: AppendAuthority) -> Result<()> {
        let Some(seat) = self.db_log.seat() else { return Ok(()) };
        if seat.log.scoped_heads.is_none() { return Ok(()); }
        let observed = seat.log.observe_head().await.map_err(log_anomaly)?;
        match self.last_restore_debt(&observed)? {
            RestoreDebt::Settled => Ok(()),
            RestoreDebt::Newest => {
                let state = self.require_prefix()?;
                let newest = state.transactions.head().meta.restores().last().ok_or_else(invalid_restore)?.at;
                self.publish_last_restore(writer_epoch, state.stream.own_lsn(Version(newest))?, None).await
            }
            RestoreDebt::Diverged => Err(invalid_restore()),
        }
    }

    /// Compares the restores this writer folded with those of a head it still owns. A successor may already have
    /// restored again, and that head says nothing about this writer's log.
    fn last_restore_debt(&self, observed: &HeadObservation) -> Result<RestoreDebt> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        if seat.names_owned(observed).is_none() { return Err(rtdb_log::no_writer()); }
        let folded = self.require_prefix()?.transactions.head().meta.restores().last()
            .map(|restore| (restore.previous_marker, restore.at));
        let held = observed.last_restore(&seat.log.db)?.map(|last| last.marker_version().0);
        Ok(restore_debt(held, folded))
    }

    /// Log records may be let go only while the head holds the newest folded restore: its evidence can be rebuilt from
    /// nothing but its record.
    pub(super) fn require_settled_restore(&self, observed: &HeadObservation) -> Result<()> {
        if self.db_log.seat().is_none_or(|seat| seat.log.scoped_heads.is_none()) { return Ok(()); }
        match self.last_restore_debt(observed)? {
            RestoreDebt::Settled => Ok(()),
            RestoreDebt::Newest | RestoreDebt::Diverged => Err(invalid_restore()),
        }
    }

    /// Ends the answers held for a reader at a cut the log has since undone, or raised its floor past.
    pub(super) async fn end_unreadable_answers(&self) -> Result<()> {
        let meta = Arc::clone(&self.require_prefix()?.transactions.head().meta);
        let restored = meta.restores().last().map_or(0, |restore| restore.at);
        let raised = match (meta.raised_floor(), self.db_log.seat()) {
            (Some(raised), Some(seat)) => raised.position.min(super::flush::history_floor_in_force(&seat.log).await?),
            _ => 0,
        };
        let floor = restored.max(raised);
        if floor == 0 { return Ok(()); }
        rtdb_reclaim_ledger::collection::CollectionRecords::new(&self.store)
            .raise_held_answer_floor(self.options.database, floor).await
    }

    /// Finishes a restore whose record this writer just made durable, through the steps a starting or recovering writer
    /// takes for an interrupted one.
    async fn finish_restore(
        &mut self, writer_epoch: AppendAuthority, at: Lsn, opening: Option<RestoredRecordOpening>,
    ) -> Result<()> {
        self.publish_last_restore(writer_epoch, at, opening).await?;
        self.end_unreadable_answers().await?;
        self.flush_read().register_roots(writer_epoch, None).await?;
        if let Some(seat) = self.db_log.seat() {
            self.arm_recovered_reaction_conversions(&seat.log).await?;
        }
        self.bound_reclaim.restart();
        self.bound_seed.restart();
        self.open_automatic_expiry().await
    }

    /// Records the restore at `at` in the retained index, then in the head. An interrupted attempt keeps its bytes.
    async fn publish_last_restore(
        &self, writer_epoch: AppendAuthority, at: Lsn, opening: Option<RestoredRecordOpening>,
    ) -> Result<()> {
        let log = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log.clone();
        let (domain, database) = (&self.options.domain, self.options.database);
        let kept = receipt_seals::restore_opening(
            self.store.as_ref(), domain, &log.db, at, log.facts(), log.verifier.replication(),
        ).await?;
        let restore = match kept {
            Some(kept) => kept,
            None => self.sealed_restore(&log, at, opening).await?,
        };
        restore.verify(&log.db, log.facts())?;
        let publication = self.flush_read().publications_under(writer_epoch)?.publication();
        let restore = receipt_seals::keep_restore_opening(
            publication.store.as_ref(), domain, database, restore, log.facts(), log.verifier.replication(),
        ).await?;
        restore.verify(&log.db, log.facts())?;
        publication.keys.publish().await?;
        if let Some(registers) = &log.scoped_heads {
            registers.publish_last_restore(&log.db, &restore).await?;
        }
        Ok(())
    }

    async fn sealed_restore(
        &self, log: &DatabaseLog, at: Lsn, opening: Option<RestoredRecordOpening>,
    ) -> Result<SealedRestore> {
        let (segment, segment_end) = log.segment_holding(at).await.map_err(log_anomaly)?
            .into_segment_or_loss()?.ok_or_else(invalid_restore)?;
        let selected = log.acknowledged_frame(&segment, at, segment_end).await?
            .into_option_or_loss()?
            .ok_or_else(|| log_anomaly(Refusal::Unreachable).with_prior_use_unknown())?;
        let opening = match opening {
            Some(opening) => opening,
            None => {
                let page = log.segments.read(&segment, at, 1).await.map_err(log_anomaly)?;
                self.db_log.open_restore_opening(&page, at, &segment).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?
            }
        };
        Ok(SealedRestore { sealed: selected.witness, frame: selected.frame, opening })
    }
}

impl Forks<'_> {

    /// Restores this database in place to system time `time` in its restorable range. A database of more than one shard restores

    ///
    /// The writer flushes and publishes its head and then appends `Restored`: from that record on, every batch after
    /// `time` reads as never written, at the head and in any as-of read between `time` and the restore, and writes go
    /// on above it. Erases are never undone, and its erase job keeps reaching its descendants.
    /// It is an append under the writer's own turn, with no seal: a writer whose segment is fenced is refused before any
    /// effect, and it holds the database for the whole restore, so no write interleaves with it. To park the database
    /// afterwards, the caller runs `restore_to`, then [`crate::SeatLifecycle::park_cold`], then [`crate::SeatLifecycle::seal_parked`].
    /// A parked database restores with [`Forks::restore_cold`] instead.
    /// Refuses `rtdb/history-window` below [`ForkHistory::restorable_range`] and `rtdb/restore-unflushed`
    /// (Busy) when rows remain above the flushed head.
    pub async fn restore_to(&mut self, time: Timestamp) -> Result<Restored> {
        // §2.10-H.19 G10, U13: the restore holds `HOLD(lineage)` from before its first read to after its last write.
        let party = self.database.take_restore_hold_party().await?;
        let restored = self.restore_under_party(time).await;
        party.release().await;
        restored
    }

    async fn restore_under_party(&mut self, time: Timestamp) -> Result<Restored> {
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        // SHARD-v2 R60 §4: a database of more than one shard restores across every owner, through its shard runtime. One woken at
        // N = 1 after merging every owner back keeps only the trail of its `Place`s and the masks of its merges, and restores its own
        // root as any database of one shard does (R60 P1 §8).
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
            let log = &seat.log;
            let observed = log.observe_head().await.map_err(log_anomaly)?;
            if seat.epoch != writer_epoch.epoch || !seat.matches_observed(&observed) {
                return Err(rtdb_log::no_writer());
            }
            let history = self.database.fork_history();
            let (floor, _) = history.restore_floor(log, &observed).await?;
            let selected = history.open_restore_basis(&observed, floor, BasisRequest::AsOf(time)).await?;
            let position = selected.cut().position();
            // Hold a read pin on the chosen restore basis across the flush so compaction,
            // floor raises, and segment trimming honour `position` (C15-10).
            let _restore_pin = self.database.read_pins.pin(
                Version(position),
                selected.recorded_time().unwrap_or(Timestamp::MIN),
            );
            self.require_restorable_lane_history(log, &observed.head, Version(position), floor.position).await?;
            rtdb_erase_ledger::retirement::require_lineage_basis(
                self.database.store.as_ref(), &self.database.options.domain, self.database.options.database, position,
            ).await?;
            let point = match self.flushed_point(selected.cut().version(), selected.recorded_time(), time).await? {
                Undo::Nothing(unchanged) => return Ok(unchanged),
                Undo::Above(point) => point,
            };
            // Re-check head retention and basis openability after flushing (C15-10): if a concurrent
            // trim or floor raise advanced past `position`, refuse before appending `Restored`.
            {
                let seat_log = &self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
                let rechecked = seat_log.observe_head().await.map_err(log_anomaly)?;
                let history = self.database.fork_history();
                let (rechecked_floor, _) = history.restore_floor(seat_log, &rechecked).await?;
                if rechecked_floor.position > position {
                    return Err(Anomaly::from_code(
                        rtdb_fold_persisted::errors::CUT_RETIRED,
                        "A concurrent floor raise or trim advanced past the selected restore basis",
                    ));
                }
                history.open_restore_basis(&rechecked, rechecked_floor, BasisRequest::Exact(Version(position))).await?;
                self.require_restorable_lane_history(seat_log, &rechecked.head, Version(position), rechecked_floor.position).await?;
            }
            let (through, root) = point.registered.identity();
            let previous_marker = point.head.meta.last_restore_marker();
            let at_lsn = self.database.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?.next;
            let at_version = self.database.require_prefix()?.stream.version(at_lsn)?;
            self.database.erasure_work().refresh_ledgers_now().await?;
            let previous = self.database.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?
                .pipeline.grant_predecessor_time();
            let time = assign_restore_commit(previous, self.database.census_moment().await?)?;
            let restore = Restore {
                position, cap: point.cap, marker_commit: Some(time), at: at_version.0, through: through.0, root,
                kept: None, scope_change: None,
                previous_marker: previous_marker.map(|marker| marker.0),
            };
            let census = self.database.erasure().masked(&point.head)
                .census_at_restore(&restore, time, &self.database.buffers, &self.database.options.memory).await?;
            let stored_census = self.database.persist_census_snapshot(writer_epoch, at_lsn, &census).await?;
            let restored_section = rtdb_history::lineage::Restored {
                cap: point.cap.0, position: rtdb_value::coord::Version(position), at: through, root, kept: None, scope_change: None,
                marker_commit_micros: time.0,
                previous_marker,
            };
            let census_section = rtdb_fold_persisted::sections::CensusSnapshot::base(stored_census.digest);
            let mut sections = vec![
                rtdb_value::schema::Framed::encode(&restored_section)?,
                rtdb_value::schema::Framed::encode(&census_section)?,
            ];
            if let Some(edit) = self.database.prepare_restore_staging_release(writer_epoch, at_lsn, at_version.0, position, time).await? {
                sections.push(rtdb_value::schema::Framed::encode(&edit)?);
            }
            let sections = rtdb_history::Entry::new(sections)?;
            let rewind = self.restored_deadlines(Version(restore.position), restore.cap, at_version, time).await?;
            let restore_opening = self.database.writes().append_restore(writer_epoch, sections, rewind).await?;
            if let Err(error) = self.database.claim_committed_census(at_version, &stored_census).await {
                tracing::warn!(database = %self.database.options.database, code = %error.code.name,
                    "Could not claim a restore census at its version");
            }
            // The record is durable. A writer that cannot finish it decides nothing more until recovery does.
            if let Err(error) = self.database.finish_restore(writer_epoch, at_lsn, restore_opening).await {
                self.database.writes().recover_unsettled();
                return Err(error.with_prior_use_unknown());
            }
            if let Err(error) = self.report_restored_deadlines().await {
                tracing::warn!(database = %self.database.options.database, code = %error.code.name,
                    "The pool still holds timers of undone row deadlines; each finds its slot gone when it fires");
            }
            // Jobs planned at the root before the restore read its files uncapped, so the next root must name the caps.
            if let Err(error) = self.database.flush_writer().publish_catalog(writer_epoch).await {
                tracing::warn!(code = %error.code.name, "The publish after a restore did not finish; the next flush publishes the caps");
            }
            Ok(Restored { cap: point.cap, at: through.0, root })
        }).await
    }

    /// The head a restore to `time` undoes, flushed and published as [`Forks::fork_point`] leaves it, with no
    /// row above its root: the only head a `Restored` is appended from.
    async fn flushed_point(&mut self, target: Version, recorded: Option<Timestamp>, asked: Timestamp) -> Result<Undo> {
        let unchanged = self.database.fork_history().at_restore_head(target)?;
        let observed = self.database.require_prefix()?.stream.version(self.database.require_prefix()?.head)?;
        if unchanged {
            let (registered, _) = self.local_retained_root(None).await?;
            let (at, root) = registered.identity();
            return Ok(Undo::Nothing(Restored { cap: asked, at: at.0, root }));
        }
        let (registered, _) = self.local_retained_root_covering(observed).await?;
        let cap = recorded.unwrap_or(Timestamp::MIN);
        let head = self.database.require_prefix()?.transactions.head().clone();
        if !head.live().last_writes().is_empty() {
            return Err(Anomaly::from_code(crate::errors::RESTORE_UNFLUSHED,
                "Rows remain above the restore's flush; restore again"));
        }
        Ok(Undo::Above(FlushedPoint { head, registered, cap }))
    }

    pub async fn restore_cold(&mut self, log: &DatabaseLog, time: Timestamp, expected: HeadVersion) -> Result<(Versioned<Head>, Restored)> {
        let retry_digest = Sha256::new().chain_update(b"rtdb.restore-cold/time")
            .chain_update(expected.0.to_be_bytes()).chain_update(time.0.to_be_bytes()).finalize().into();
        let observed = match &log.scoped_heads {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_anomaly)?;
        if observed.head.version != expected { return Err(head_moved()); }
        let parked = self.open_restore_base(log, &observed.head).await?.ok_or_else(unrooted_restore)?;
        let to = self.database.fork_history().resolve_restore_time(log, &observed, time).await?;
        let scope = RestoreScopeChange {
            database: log.database().into_bytes(), retry_digest, predecessor_epoch: observed.writer_epoch,
            successor_epoch: successor_epoch(expected)?, pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(),
            cut_time_micros: None, proof: None, kept_database: None,
        };
        let (head, recorded) = self.restore_cold_cut(log, to, expected, scope, None).await?;
        Ok((head, Restored {
            cap: recorded.map_or(time, |recorded| recorded.restore.cap),
            at: parked.root_publish.through.0, root: parked.root_publish.root,
        }))
    }

    /// The private segment's only batch is the restore record. A retry fences the segment, then reads back any record
    /// the fence recovered. The cut proof and the Exact marker are durable before the successor becomes visible.
    pub async fn restore_cold_cut(
        &mut self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange,
        custody_edep: Option<u64>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        // §2.10-H.19 G10: a parked issuer's restore takes `HOLD(lineage)` as an awake one's does.
        let party = self.database.take_restore_hold_party().await?;
        let restored = Box::pin(self.restore_private(log, to, expected, scope, custody_edep)).await;
        party.release().await;
        restored
    }

    async fn restore_private(
        &mut self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange,
        custody_edep: Option<u64>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        if self.database.seat.phase.writer().is_some() {
            return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE, "An awake writer restores with restore_to"));
        }
        if scope.database != log.database().into_bytes() || scope.pool != log.db.pool.name.as_str() || scope.cell != log.db.cell.as_str() {
            return Err(invalid_restore());
        }
        self.database.check_quarantine(log).await?;
        let retry = scope.retry_digest;
        let mut saved = self.database.fork_history().recorded_restore(retry).await?;
        let saved_head = self.database.fork_history().recorded_stamped_head(retry).await?;
        let (base, working, claim) = if let Some(registers) = &log.scoped_heads {
            let pending = registers.restore_state(&log.db, retry, scope.predecessor_epoch).await.map_err(log_anomaly)?;
            let (base, working, claim) = match pending {
                Some(heads) => heads,
                None if saved.is_some() || saved_head.is_some() => return Ok((log.head().await.map_err(log_anomaly)?, saved)),
                None => {
                    self.settle_restore_base(log, &log.head().await.map_err(log_anomaly)?).await?;
                    registers.begin_restore(&log.db, expected, retry, scope.predecessor_epoch).await.map_err(log_anomaly)?
                }
            };
            (base, working, Some(claim))
        } else {
            let head = log.head().await.map_err(log_anomaly)?;
            if saved.is_some() || saved_head.is_some() { return Ok((head, saved)); }
            if head.version != expected { return Err(head_moved()); }
            self.settle_restore_base(log, &head).await?;
            (head.clone(), head, None)
        };
        let ordinary_log = log;
        let bound = claim.as_ref().map(|held| log.for_restore(held)).transpose().map_err(log_anomaly)?;
        let log = bound.as_ref().unwrap_or(ordinary_log);
        rtdb_log::head_annex::HeadAnnex::decode(&base.annex).ok_or_else(|| log_anomaly(Refusal::Corrupted))?;
        let scope = RestoreScopeChange { successor_epoch: successor_epoch(base.version)?, ..scope };
        let epoch = AppendAuthority::succeeding(&base).ok_or_else(invalid_restore)?;
        let at = next(base.value.recorded())?;
        if working.version > base.version && matches!(working.value, Head::Cold(..)) {
            let admission = self.admit_restored_head(log, epoch, at).await?;
            if let Some(recorded) = &saved_head {
                if recorded.publication_epoch != scope.successor_epoch || recorded.serving_epoch != scope.predecessor_epoch {
                    return Err(invalid_restore());
                }
                self.expose_stamped_head(log, epoch, &working, recorded, admission).await?;
                return Ok((working, None));
            }
            if saved.is_none() {
                saved = self.database.fork_history().recorded_restore(retry).await?;
            }
            let recorded = saved.as_ref().ok_or_else(invalid_restore)?;
            let bound = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
            if !matches_restore(&scope, to, recorded.restore.position, bound) { return Err(invalid_restore()); }
            self.expose_restore(log, epoch, &working, recorded, admission).await?;
            return Ok((working, saved));
        }

        let opened = match self.open_restore_base(log, &base).await {
            Err(error) if claim.is_none()
                || !matches!(error.category(), AnomalyCategory::Unsupported | AnomalyCategory::Incorrect) => return Err(error),
            opened => opened,
        };
        let segment = working.value.segment();
        let attempt = match (&claim, segment.as_ref()) {
            (None, _) => RestoreAttempt::Unscoped,
            (Some(claim), None) => RestoreAttempt::Claimed(claim),
            (Some(_), Some(segment)) => {
                if segment.genesis.base != next(base.value.recorded())? { return Err(invalid_restore()); }
                RestoreAttempt::Fenced(log.fence_restore(segment).await?)
            }
        };
        let opened = match opened {
            Ok(parked) => parked,
            Err(error) => {
                attempt.decline().await?;
                return Err(error);
            }
        };
        // The register's own refusal would come once the record is committed and the head Cold, where every retry meets it.
        let admission = match self.admit_restored_head(log, epoch, at).await {
            Err(error) if error.code == rtdb_reclaim_ledger::errors::ROOT_REGRESSED && attempt.uncommitted() => {
                attempt.decline().await?;
                return Err(error);
            }
            admitted => admitted?,
        };
        if self.database.fork_history().at_restore_head(Version(to.position))? && let Some(cover) = custody_edep {
            let exact = self.database.fork_history().exact_restore_cut(log, to).await;
            if exact.as_ref().is_err_and(|error| matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Incorrect)) {
                attempt.decline().await?;
            }
            let (time, _) = exact?;
            let head = self.append_stamped_head(log, &base, working, &attempt, opened.as_ref(), &scope, Version(to.position), time, cover.clone(), admission).await?;
            return Ok((head, None));
        }
        let Some(parked) = opened else {
            let exact = self.database.fork_history().exact_restore_cut(log, to).await;
            attempt.decline().await?;
            exact?;
            return Ok((base, None));
        };
        let hold_gate = self.database.family_hold_gate(log.database(), scope.successor_epoch, parked.through)?;
        let recovered = Self::recover_restore_frame(log, &attempt, at, hold_gate.as_deref()).await?;
        let mut private = None;
        let (frame, accepted, restore_opening) = match &recovered {
            Some((segment, _, page)) => {
                let db_log = &self.database.db_log;
                let accepted = db_log.open_frame(page, at, segment).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
                let opening = db_log.open_restore_opening(page, at, segment).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
                (page.records[0].1.clone(), accepted, opening)
            },
            None => {
                let history = self.database.fork_history();
                let exact: Result<_> = async {
                    let exact = history.exact_restore_cut(log, to).await?;
                    let floor = RestorableFloor::from_head(&base).map_err(log_anomaly)?.position;
                    self.require_restorable_lane_history(log, &base, Version(to.position), floor).await?;
                    Ok(exact)
                }.await;
                let unchanged = history.at_restore_head(Version(to.position))?;
                if exact.is_err() || unchanged {
                    if unchanged || exact.as_ref().is_err_and(|error| matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Incorrect)) {
                        attempt.decline().await?;
                    }
                    exact?;
                    return Ok((base, None));
                }
                let (time, proof) = exact?;
                let proof = proof.ok_or_else(invalid_restore)?;
                if log.scoped_heads.is_none() {
                    let current = log.head().await.map_err(log_anomaly)?;
                    if current.version != working.version {
                        return Err(head_moved());
                    }
                    let current_floor = RestorableFloor::from_head(&current).map_err(log_anomaly)?;
                    if current_floor.position > to.position {
                        return Err(Anomaly::from_code(
                            rtdb_fold_persisted::errors::CUT_RETIRED,
                            "A concurrent floor raise or trim advanced past the selected restore basis",
                        ));
                    }
                }
                let cap = match (&proof, time) {
                    (RestoreCutProof::ForkBirth(_), None) => history.restore_cap_time(Version(to.position)).await?,
                    _ => time,
                };
                let record_scope = RestoreScopeChange { cut_time_micros: time.map(|time| time.0), proof: Some(proof), ..scope.clone() };
                let cap_time = cap.unwrap_or(Timestamp::MIN);
                let version = self.database.require_prefix()?.stream.version(at)?;
                // The family party held here admits no new erase, so this reading covers every erase the restore follows.
                self.database.erasure_work().refresh_ledgers_now().await?;
                let erased = self.database.erasure_reader.current().latest_inherited();
                let head = self.database.erasure().masked(self.database.require_prefix()?.transactions.head());
                let previous_marker = head.meta.last_restore_marker();
                let fence = match self.database.options.census_fence_reader.as_ref() {
                    Some(reader) => reader
                        .read(&Cell::new(log.db.cell.as_str()), Db(log.database())).await?
                        .map_or(Timestamp::MIN, Timestamp),
                    None => Timestamp::MIN,
                };
                let previous = head.meta.grant_predecessor(Some(head.cut().system_time), erased);
                let observed = rtdb_log::KeeperTime::new(log).witness().await?.upper()
                    .max(fence).max(head.meta.census_fold().moment_time());
                let time = assign_restore_commit(previous, observed)?;
                let restore = Restore {
                    position: to.position, cap: cap_time, marker_commit: Some(time), at: version.0,
                    through: parked.root_publish.through.0, root: parked.root_publish.root,
                    kept: None, scope_change: Some(record_scope.clone()),
                    previous_marker: previous_marker.map(|marker| marker.0),
                };
                let census = head.census_at_restore(
                    &restore, time, &self.database.buffers, &self.database.options.memory,
                ).await?;
                let stored_census = self.database.persist_census_snapshot(epoch, at, &census).await?;
                let restored_section = rtdb_history::lineage::Restored {
                    cap: cap_time.0, position: rtdb_value::coord::Version(to.position), at: parked.root_publish.through,
                    root: parked.root_publish.root, kept: None, scope_change: Some(record_scope),
                    marker_commit_micros: time.0,
                    previous_marker,
                };
                let census_section = rtdb_fold_persisted::sections::CensusSnapshot::base(stored_census.digest);
                let mut sections = vec![
                    rtdb_value::schema::Framed::encode(&restored_section)?,
                    rtdb_value::schema::Framed::encode(&census_section)?,
                ];
                if let Some(edit) = self.database.prepare_restore_staging_release(epoch, at, version.0, to.position, time).await? {
                    sections.push(rtdb_value::schema::Framed::encode(&edit)?);
                }
                if let Some(cover) = custody_edep {
                    use rtdb_fold_persisted::history::custody_edep::CustodyEdep;
                    sections.push(rtdb_value::schema::Framed::encode(&CustodyEdep(cover))?);
                }
                let sections = rtdb_history::Entry::new(sections)?;
                let mut entry = Entry {
                    epoch: WriterEpoch(scope.successor_epoch), witnessed: Vec::new(), fork: None, sections, coordinates: Default::default(),
                    record: Record::Beacon,
                };
                let seat = Self::reserve_restore_segment(log, working.version, at).await?;
                let frame_log = self.restore_frame_log(log, seat.1.segment(), entry.epoch);
                let frame = self.seal_restore_entry(&frame_log, at, &mut entry).await?;
                if let Err(error) = self.database.claim_committed_census(version, &stored_census).await {
                    tracing::warn!(database = %self.database.options.database, code = %error.code.name,
                        "Could not claim a parked restore census at its version");
                }
                private = Some(seat);
                let restore_opening = frame.restore_opening.ok_or_else(invalid_restore)?;
                (frame.record, frame.accepted, restore_opening)
            }
        };
        let expected_previous = self.database.require_prefix()?.transactions.head().meta.last_restore_marker();
        let DecodedEntry { entry, charge, digest, .. } = self.database.db_log.decode_charged(at, &accepted)?;
        let Some(restored_section) = entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME) else {
            return Err(invalid_restore());
        };
        let rtdb_history::lineage::Restored { position, at: through, root, scope_change: Some(bound), kept: None, previous_marker, .. } = restored_section.decode()? else {
            return Err(invalid_restore());
        };
        if !frame.masking || through != parked.root_publish.through || root != parked.root_publish.root
            || previous_marker != expected_previous || !matches_restore(&scope, to, position.0, &bound)
        {
            return Err(invalid_restore());
        }
        let stored = rtdb_fold_core::digest::stored_frame_digest(&accepted);
        let unsent = private.as_ref().map(|(_, writer)| writer.segment().clone());
        self.fold_restore_record(log, unsent, at, (entry, charge), (stored, digest)).await?;

        let (hot, segment, keeper_chain) = match recovered {
            Some((segment, chain, _)) => (working, segment, chain),
            None => Self::commit_restore_frame(log, private.ok_or_else(invalid_restore)?, at, frame, hold_gate.as_deref()).await?,
        };
        let seal = log.segments.seal_holding(&segment, at).await.map_err(log_anomaly)?;
        if seal.previous_last != parked.through || seal.last != at || seal.chain != keeper_chain {
            return Err(invalid_restore());
        }
        self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?.stand_on_restore(&segment, &seal)?;
        let marker = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
        let frame_opening = rtdb_log::segment_log::commitment::StoredFrame::opening(&accepted)?;
        let sealed_batch = rtdb_log::sealed_frame::SealedFrames::open(marker.clone(), vec![frame_opening.clone()], log.verifier.replication())
            .map_err(restore_proof_error)?;
        let [frame_proof] = <[rtdb_log::sealed_frame::FrameProof; 1]>::try_from(sealed_batch.into_parts().1).map_err(|_| invalid_restore())?;
        let sealed_restore = rtdb_log::sealed_frame::SealedRestore {
            sealed: marker.clone(),
            frame: frame_proof,
            opening: restore_opening,
        };
        let sealed_restore_bytes = sealed_restore.encode(log.facts())?;
        let restore = self.database.require_prefix()?.transactions.head().meta.restores().last().cloned()
            .ok_or_else(invalid_restore)?;
        let recorded = RecordedRestore {
            restore,
            marker: restore_seal(digest, marker)?,
            sealed_restore: sealed_restore_bytes.clone(),
        };
        // The record's batch can be signed again after an earlier attempt kept its evidence. What it kept is the answer.
        let (recorded, sealed_restore) = match saved {
            Some(saved) if saved.witnesses_record_of(&recorded) => {
                let kept = rtdb_log::sealed_frame::SealedRestore::decode_with_replication(
                    &saved.sealed_restore, log.facts(), log.verifier.replication(),
                ).map_err(restore_proof_error)?;
                (saved, kept)
            }
            Some(_) => return Err(invalid_restore()),
            None => (recorded, sealed_restore),
        };

        let chain = rtdb_tx::replay::published_chain(&parked.root_publish)
            .link(at.0, digest, rtdb_fold_core::digest::chain_link).ok_or_else(invalid_restore)?;
        // The restored root answers for the history the head it replaces held: the floor in force before the restore.
        let history_floor = RestorableFloor::from_head(&base).map_err(log_anomaly)?.position;
        let lane = self.require_restorable_lane_history(log, &base, Version(recorded.restore.position), history_floor).await?;
        let root = self.database.flush_writer().cut_root(epoch, at, chain, at, history_floor, lane, parked.owed.clone()).await?;
        let publication = self.database.flush_read().publications_under(epoch)?.publication();
        let options = &self.database.options;
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.replication());
        let range = archive_range(&segment, at);
        let pack = if !archive.contains(range).await? {
            let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[frame_opening], log.verifier.replication())?;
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
        self.expose_restore(log, epoch, &sealed, &recorded, admission).await?;
        let sealed = if log.scoped_heads.is_none()
            && let Some(roots) = restored_deadlines
        {
            ordinary_log.compare_row_deadline_roots(sealed, roots).await.map_err(write_anomaly)?
        } else {
            sealed
        };
        Ok((sealed, Some(recorded)))
    }

    /// Drops the parked segment through the public head, before a claim gives the restore its private view. A claim can be
    /// cancelled back to this head, so nothing named through its view may destroy a key. Every claim follows this step.
    /// A register that would refuse the restored root refuses here, with the parked head and its segment in place.
    async fn settle_restore_base(&mut self, log: &DatabaseLog, base: &Versioned<Head>) -> Result<()> {
        if !matches!(base.value, Head::Cold(..)) || base.value.checkpoint().is_none() { return Ok(()); }
        let epoch = AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?;
        self.admit_restored_head(log, epoch, next(base.value.recorded())?).await?;
        self.open_restore_base(log, base).await?;
        self.drop_parked_restore_segment(log, base).await
    }

    /// The register's permission for the head this restore seals under `epoch` at `at`, the record it adds to its parked base.
    async fn admit_restored_head(&self, log: &DatabaseLog, epoch: AppendAuthority, at: Lsn) -> Result<ParkAdmission> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref())
            .admit_park(log.database(), epoch, at.0).await
    }

    async fn drop_parked_restore_segment(&mut self, log: &DatabaseLog, base: &Versioned<Head>) -> Result<()> {
        if let Some(checkpoint) = base.value.checkpoint() {
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
            match log.probe_parked_retirement(checkpoint, self.database.options.parent_roots.as_ref()).await.map_err(log_anomaly)? {
                None => {}
                Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: None }) => {
                    let header = checkpoint.genesis();
                    let barrier = Uuid::from_u128(header.id().0);
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent {
                        base: header.base.0,
                        end: checkpoint.through.0,
                        begins_log: false, predecessor: None,
                    };
                    records.record_outstanding_segment_drop(log.database(), barrier, extent).await?;
                    let _ = records.settle_observed_tombstone(log, header.id(), extent).await?;
                    let retirements = records.segment_retirements(log.database()).await?;
                    if !rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                        &retirements, barrier, header.base.0, checkpoint.through.0,
                    ) {
                        return Err(Anomaly::from_code(
                            crate::errors::PARK_TAIL_RETAINED,
                            "The purged parked restore segment lacks a tiled predecessor prefix",
                        ));
                    }
                }
                Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: Some(segment) }) => {
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent::fenced(&segment.genesis, checkpoint.through);
                    records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(segment.id.0), extent).await?;
                    let _ = records.settle_observed_tombstone(log, segment.id, extent).await?;
                    let has_unretired = crate::recovery::walk_covered_predecessors(
                        log, self.database.store.as_ref(), &segment, None,
                    ).await?;
                    let retirements = records.segment_retirements(log.database()).await?;
                    if has_unretired || !rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                        &retirements, Uuid::from_u128(segment.id.0), segment.genesis.base.0, checkpoint.through.0,
                    ) {
                        return Err(Anomaly::from_code(
                            crate::errors::PARK_TAIL_RETAINED,
                            "An older segment predecessor is still unretired ahead of the tombstoned parked restore segment",
                        ));
                    }
                }
                Some(rtdb_log::SegmentRetirementProbe::Undropped { segment, key: rtdb_log::SegmentKeyState::Live }) => {
                    let walked_unretired = crate::recovery::walk_covered_predecessors(
                        log, self.database.store.as_ref(), &segment, None,
                    ).await?;
                    let older_outstanding = records.outstanding_segment_drops(log.database()).await?
                        .into_iter()
                        .any(|(_, record)| record.extent.end < segment.genesis.base.0);
                    if walked_unretired || older_outstanding {
                        let extent = rtdb_reclaim_ledger::collection::SegmentExtent::fenced(&segment.genesis, checkpoint.through);
                        records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(segment.id.0), extent).await?;
                        return Err(Anomaly::from_code(
                            crate::errors::PARK_TAIL_RETAINED,
                            "An older segment predecessor is still unretired ahead of the parked restore segment",
                        ));
                    }
                    // A park that stopped between its seal and its register write left this root pending.
                    if !records.read_root_register(log.database()).await?.is_some_and(|register| register.selects_seal(checkpoint)) {
                        rtdb_fold_persisted::durable_roots::register_woken_root(
                            self.database.store.as_ref(), log.database(),
                            AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?, checkpoint,
                        ).await?;
                    }
                    self.database.write_view().drop_parked_history(log, &segment, checkpoint).await?;
                }
                Some(rtdb_log::SegmentRetirementProbe::Undropped { segment, key }) => {
                    crate::recovery::walk_covered_predecessors(log, self.database.store.as_ref(), &segment, None).await?;
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent::fenced(&segment.genesis, checkpoint.through);
                    records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(segment.id.0), extent).await?;
                    return Err(log_anomaly(rtdb_log::SegmentRetirementProbe::unresolved_refusal(&key, None)));
                }
                Some(rtdb_log::SegmentRetirementProbe::Unresolved { key, keeper }) => {
                    let header = checkpoint.genesis();
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent {
                        base: header.base.0,
                        end: checkpoint.through.0,
                        begins_log: false, predecessor: None,
                    };
                    records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(header.id().0), extent).await?;
                    return Err(log_anomaly(rtdb_log::SegmentRetirementProbe::unresolved_refusal(&key, keeper.as_ref())));
                }
            }
        }
        Ok(())
    }

    /// Folds the restore record. A fold that refuses a record not yet sent declines the attempt: the fence shows that the
    /// private segment `unsent` holds nothing and lets nothing in later, so the head returns to its parked base. Without
    /// that the pending restore would stay, and each retry would meet the same refusal with the database unavailable. A
    /// record recovered from the segment (`unsent` is `None`) is committed, so its attempt stands.
    pub(super) async fn fold_restore_record(
        &mut self, log: &DatabaseLog, unsent: Option<SegmentRef>, at: Lsn, (entry, charge): (Entry<Record>, u64),
        (stored, digest): ([u8; 32], [u8; 32]),
    ) -> Result<()> {
        let state = self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?;
        let folded = match state.apply_log(&self.database.db_log, at, entry, charge).await {
            Ok(_) => state.read_back(stored, digest),
            Err(refused) => Err(refused),
        };
        if let (Err(_), Some(segment)) = (&folded, &unsent) {
            log.fence_restore(segment).await?.cancel_empty().await.map_err(log_anomaly)?;
        }
        folded.map(|_| ())
    }

    #[allow(clippy::too_many_arguments)]
    async fn append_stamped_head(
        &mut self, log: &DatabaseLog, base: &Versioned<Head>, working: Versioned<Head>,
        attempt: &RestoreAttempt<'_>, parked: Option<&rtdb_fold_persisted::durable_roots::RootRef>, scope: &RestoreScopeChange,
        cut: Version, time: Option<Timestamp>, cover: u64, admission: ParkAdmission,
    ) -> Result<Versioned<Head>> {
        use rtdb_fold_persisted::history::custody_edep::EdepHeadRestore;

        let Head::Cold(cold_head) = &base.value else { return Err(invalid_restore()) };
        let through = cold_head.cut.through;
        let at = next(through)?;
        let cold = ColdImage::of_cold_head(&base.value).ok_or_else(invalid_restore)?.decode()?;
        let basis = match (parked, cold.imported()) {
            (Some(root), _) => rtdb_tx::replay::published_chain(&root.root_publish),
            (None, Some(imported)) => rtdb_tx::replay::published_chain(&imported.root_publish),
            (None, None) => rtdb_tx::replay::seeded_chain(log.database(), through),
        };
        let marker = EdepHeadRestore { cut, retry_digest: scope.retry_digest };
        let sections = marker.entry(cover.clone())?;
        let gate = self.database.family_hold_gate(log.database(), scope.successor_epoch, through)?;
        let recovered = Self::recover_restore_frame(log, attempt, at, gate.as_deref()).await?;
        let mut private = None;
        let (frame, accepted) = if let Some((segment, _, page)) = &recovered {
            let accepted = self.database.db_log.open_frame(page, at, segment).await
                .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
            (page.records[0].1.clone(), accepted)
        } else {
            let mut entry = Entry {
                epoch: WriterEpoch(scope.successor_epoch), record: Record::Beacon, sections,
                witnessed: Vec::new(), fork: None, coordinates: Default::default(),
            };
            let first = self.database.prepare_birth_append(&cold, parked.is_none()).await?;
            let stream = self.database.require_prefix()?.stream;
            self.drop_parked_restore_segment(log, base).await?;
            let seat = Self::reserve_restore_segment(log, working.version, at).await?;
            let frame_log = self.restore_frame_log(log, seat.1.segment(), entry.epoch);
            let frame = if let Some(first) = first {
                let mut stored_census = None;
                if matches!(first, rtdb_tx::log_entry::GenesisAppend::Forked { .. }) {
                    let mut sections = entry.sections.sections().to_vec();
                    if let Some(admission) = self.database.applied_head()?.meta.inherited_birth_admission()? {
                        sections.push(rtdb_value::schema::Framed::encode(&admission)?);
                    }
                    let epoch = AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?;
                    if let Some((section, stored)) = self.database.persist_birth_census(epoch, at).await? {
                        sections.push(section);
                        stored_census = Some(stored);
                    }
                    entry.sections = rtdb_history::Entry::new(sections)?;
                }
                let frame = frame_log.encode_genesis(at, stream, &mut entry, &first).await?;
                if let Some(stored) = &stored_census {
                    self.database.claim_birth_census(at, stored).await?;
                }
                frame
            } else {
                self.seal_restore_entry(&frame_log, at, &mut entry).await?
            };
            private = Some(seat);
            (frame.record, frame.accepted)
        };
        let DecodedEntry { entry, charge, digest, .. } = self.database.db_log.decode_charged(at, &accepted)?;
        if frame.masking || entry.record != Record::Beacon || EdepHeadRestore::read(&entry.sections)? != Some((marker, cover)) {
            return Err(invalid_restore());
        }
        let stored = rtdb_fold_core::digest::stored_frame_digest(&accepted);
        let unsent = private.as_ref().map(|(_, writer)| writer.segment().clone());
        self.fold_restore_record(log, unsent, at, (entry, charge), (stored, digest)).await?;
        let (hot, segment, keeper_chain) = match recovered {
            Some((segment, chain, _)) => {
                self.drop_parked_restore_segment(log, base).await?;
                (working, segment, chain)
            }
            None => Self::commit_restore_frame(log, private.ok_or_else(invalid_restore)?, at, frame, gate.as_deref()).await?,
        };
        let seal = log.segments.seal_holding(&segment, at).await.map_err(log_anomaly)?;
        if seal.previous_last != through || seal.last != at || seal.chain != keeper_chain
            || VerifiedSeal::verify(&segment.genesis, &seal).is_err()
        {
            return Err(invalid_restore());
        }
        self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?.stand_on_restore(&segment, &seal)?;

        let epoch = AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?;
        let chain = basis
            .link(at.0, digest, rtdb_fold_core::digest::chain_link).ok_or_else(invalid_restore)?;
        let floor = RestorableFloor::from_head(base).map_err(log_anomaly)?.position;
        let lane = self.require_restorable_lane_history(log, base, cut, floor).await?;
        let root = self.database.flush_writer().cut_root(
            epoch, at, chain, cold_head.cut.last_masking, floor, lane, cold.owed().to_vec(),
        ).await?;
        let publication = self.database.flush_read().publications_under(epoch)?.publication();
        let options = &self.database.options;
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.replication());
        let opening = rtdb_log::segment_log::commitment::StoredFrame::opening(&accepted)?;
        let range = archive_range(&segment, at);
        if !archive.contains(range).await? {
            let opening = opening.clone();
            let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[opening], log.verifier.replication())?;
            let pack = archive.keep(publication.store.as_ref(), range, pack).await?;
            publication.keys.publish().await?;
            archive.publish(pack).await?;
        }
        let birth = if opening.header.is_genesis() && log.scoped_heads.is_some() {
            let witness = WriterSeal { genesis: segment.genesis, seal: Some(seal) };
            let batch = rtdb_log::sealed_frame::SealedFrames::open(witness, vec![opening], log.verifier.replication())?;
            Some(SealedBirth::from_batch(batch)?)
        } else {
            None
        };
        let recorded = RecordedHeadRestore {
            database: *log.database().as_bytes(), retry: scope.retry_digest, at: at.0,
            time_micros: time.map(|time| time.0), frame_digest: digest, publication_epoch: scope.successor_epoch,
            serving_epoch: scope.predecessor_epoch,
        };
        receipt_seals::record_restore(publication.store.as_ref(), &options.domain, options.database, &recorded.retry, recorded.encode()?).await?;
        publication.keys.publish().await?;
        let park = root.park(keeper_chain)?;
        let sealed = match birth {
            Some(proof) => log.seal_parked_with_birth(hot.version, park, recorded.cut(), &proof).await,
            None => log.seal_parked(hot.version, park, recorded.cut()).await,
        }.map_err(write_anomaly)?;
        self.expose_stamped_head(log, epoch, &sealed, &recorded, admission).await?;
        Ok(sealed)
    }

    async fn expose_stamped_head(
        &self, log: &DatabaseLog, epoch: AppendAuthority, head: &Versioned<Head>, recorded: &RecordedHeadRestore,
        admission: ParkAdmission,
    ) -> Result<()> {
        if head.value.recorded().0 != recorded.at || recorded.publication_epoch != epoch.epoch.0 {
            return Err(invalid_restore());
        }
        let image = ColdImage::of_cold_head(&head.value).ok_or_else(invalid_restore)?;
        let stored = rtdb_fold_persisted::durable_roots::publication::put_cold(
            self.database.store.as_ref(), log.database(), epoch.epoch.0, &image,
        ).await?;
        self.database.flush_read().register_parked_root(epoch, head, admission, stored).await?;
        if log.scoped_heads.is_some() {
            log.expose_restore(recorded.retry, head, recorded.cut(), None).await?;
        }
        Ok(())
    }

    async fn require_restorable_lane_history(
        &self, log: &DatabaseLog, observed: &Versioned<Head>, cap: Version, floor: u64,
    ) -> Result<Option<Version>> {
        let after = self.database.reaction_history_at(log, observed, Some(cap)).await?;
        if after.is_some_and(|after| after.0 < floor) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The restored lane's feed history lies below the keeper floor"));
        }
        Ok(after)
    }

    async fn stage_restored_row_deadlines(
        &self, log: &DatabaseLog, base: &Versioned<Head>, position: u64, cap: Timestamp, restore_at: u64,
    ) -> Result<Option<rtdb_log::deadline::RowDeadlineRoots>> {
        use rtdb_row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::{RowDeadlineHead, RowDeadlineRoots};
        use rtdb_store::register::Pool;

        let Some(objects) = self.database.options.row_deadline_store.as_ref() else { return Ok(None); };
        let RowDeadlineHead::Open(pre_roots) = log.read_row_deadline_head(base).await.map_err(log_anomaly)? else {
            return Ok(None);
        };
        let witnessed_upper = rtdb_log::KeeperTime::new(log).witness().await?.upper();
        let Some(rewind) = self.restored_deadlines(Version(position), cap, Version(restore_at), witnessed_upper).await? else {
            return Ok(None);
        };
        let (head, restored_cut) = (self.database.require_prefix()?.transactions.head(), rewind.cut);
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.database.options.memory, &pool, Db(log.database()));
        if pre_roots == RowDeadlineRoots::default() && rewind.folded.is_empty() && !super::expiry::has_expiry_indexes(head, restored_cut) {
            return Ok(None);
        }
        let (next, _) = index.stage_rewind(pre_roots, rewind).await?;
        let next = self.database.seed_automatic_expiry(head, &index, next, restored_cut, restore_at).await?;
        Ok(Some(next))
    }

    /// What a restore to `position` recorded at `marker` returns the row deadlines to; `None` without a deadline store.
    async fn restored_deadlines(
        &self, position: Version, cap: Timestamp, marker: Version, witnessed_upper: Timestamp,
    ) -> Result<Option<rtdb_row_deadlines::RestoredDeadlines>> {
        if self.database.options.row_deadline_store.is_none() { return Ok(None); }
        let cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), position.0),
            system_time: cap,
        };
        let folded = rtdb_fold_persisted::persisted::folded_row_deadlines(
            &self.database.erasure().masked(self.database.require_prefix()?.transactions.head()),
            &self.database.buffers, &self.database.options.memory, cut,
        ).await?;
        Ok(Some(rtdb_row_deadlines::RestoredDeadlines { folded, cut, marker, witnessed_upper }))
    }

    /// Brings the pool's timers in step with the slots a restore settled. The timers the restore arms were armed before its
    /// record, so this only withdraws those it undid.
    async fn report_restored_deadlines(&self) -> Result<()> {
        use rtdb_row_deadlines::{RowDeadlineIndex, armed_timers, pending_timers};
        use rtdb_log::deadline::RowDeadlineHead;
        use rtdb_store::register::Pool;

        let options = &self.database.options;
        let (Some(objects), Some(reporter)) = (&options.row_deadline_store, &options.due_reporter) else { return Ok(()) };
        let log = &self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        let observed = log.head().await.map_err(log_anomaly)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(log_anomaly)? else { return Ok(()) };
        let pool = Pool::new(log.db.pool.name.as_str());
        let slots = RowDeadlineIndex::new(objects, &options.memory, &pool, Db(log.database())).all_slots(roots).await?;
        let armed: Vec<crate::due::RowDeadlineDue> = armed_timers(&slots).iter().map(crate::due::RowDeadlineDue::from).collect();
        let fired: Vec<crate::due::RowDeadlineDue> = pending_timers(&slots).iter().map(crate::due::RowDeadlineDue::from).collect();
        reporter.reconcile_row_deadlines(options.database, &armed, &fired).await
    }

    async fn open_restore_base(&mut self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Option<rtdb_fold_persisted::durable_roots::RootRef>> {
        checked_head(log, &head.value)?;
        let image = ColdImage::of_cold_head(&head.value)
            .ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_AWAKE, "The restore needs a parked head"))?;
        let cold = image.decode()?;
        let parked = if let ColdRoot::Root(_) = &cold {
            let registered = RegisteredRetainedRoot::parked(self.database.store.as_ref(), log.database(), &image).await?;
            Some(self.install_registered_root(registered, &image).await?)
        } else {
            self.install_cold(&cold).await?;
            None
        };
        let database = &mut self.database;
        let Some(parked) = parked else { return Ok(None); };
        database.options.parent_roots.remember(log.db.clone(), &head.value, log.verifier.as_ref());
        rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(database.store.as_ref(), log.database(), head.version.0, &image).await?;
        Ok(Some(parked))
    }

    /// §2.10-H.19 G11 step 4. Gate the resend of an empty segment.
    /// A frame already recovered from that segment must be exposed.
    async fn recover_restore_frame(
        log: &DatabaseLog, attempt: &RestoreAttempt<'_>, at: Lsn,
        hold_gate: Option<&rtdb_lineage::lineage::hold_fence::HoldGate>,
    ) -> Result<Option<(SegmentRef, [u8; 32], logkeeper_contract::AcceptedPage)>> {
        let RestoreAttempt::Fenced(fence) = attempt else { return Ok(None) };
        let segment = fence.segment();
        if segment.genesis.base != at { return Err(invalid_restore()); }
        if fence.is_empty() {
            if let Some(gate) = hold_gate {
                match rewind_ticket(gate, at).await {
                    Ok(ticket) => ticket.unsent(),
                    Err(error) => {
                        fence.cancel_empty().await.map_err(log_anomaly)?;
                        return Err(error);
                    }
                }
            }
            return Ok(None);
        }
        let (end, chain) = fence.recovered();
        if end != at { return Err(invalid_restore()); }
        let page = log.segments.read(segment, at, 1).await.map_err(log_anomaly)?;
        if page.segment != segment.id || page.from != at || page.records.len() != 1 { return Err(invalid_restore()); }
        Ok(Some((segment.clone(), chain, page)))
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
        log.encode(at, self.database.require_prefix()?.stream, entry).await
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
        at: Lsn, frame: rtdb_log::segment_log::SealedRecord,
        hold_gate: Option<&rtdb_lineage::lineage::hold_fence::HoldGate>,
    ) -> Result<(Versioned<Head>, SegmentRef, [u8; 32])> {
        let segment = writer.segment().clone();
        // A parked predecessor alone cannot settle a rewind that has already started: the gate is checked on the new
        // stand, after the seal (§2.10-H.19 G11 step 1). A refused rewind leaves its segment fenced empty, and the register
        // returns to its base (step 4).
        let ticket = match hold_gate {
            Some(gate) => match rewind_ticket(gate, at).await {
                Ok(ticket) => Some(ticket),
                Err(error) => {
                    log.fence_restore(&segment).await?.cancel_empty().await.map_err(log_anomaly)?;
                    return Err(error);
                }
            },
            None => None,
        };
        // The append worker and fence both check the current head of the private restore.
        log.check_cell_writer().await.map_err(log_anomaly)?;
        let records = vec![frame.into_record()];
        let ceiling = log.bounded_append(None);
        let expected = logkeeper_contract::AppendExpectation::for_records(segment.id, at, &records, ceiling)
            .ok_or_else(invalid_restore)?;
        let pending = writer.append_with_ceiling(at, records, ceiling).map_err(write_anomaly)?;
        let verified = pending.resolve_verified(&segment, &expected, log.verifier.as_ref()).await.map_err(|error| match error {
            logkeeper_contract::VerifiedAppendError::Write(error) => write_anomaly(error),
            logkeeper_contract::VerifiedAppendError::ExpectationMismatch
            | logkeeper_contract::VerifiedAppendError::InvalidAck(_) => invalid_restore(),
        })?;
        log.check_cell_writer().await.map_err(|error| log_anomaly(error).with_prior_use_unknown())?;
        drop(ticket);
        let (end, chain) = log.fence_restore(&segment).await?.recovered();
        if verified.end() != at || end != at || verified.chain() != chain { return Err(invalid_restore()); }
        Ok((head, segment, chain))
    }

    async fn expose_restore(
        &self, log: &DatabaseLog, epoch: AppendAuthority, head: &Versioned<Head>, recorded: &RecordedRestore,
        admission: ParkAdmission,
    ) -> Result<()> {
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        if scope.successor_epoch != epoch.epoch.0 { return Err(invalid_restore()); }
        let last_restore = SealedRestore::decode_with_replication(&recorded.sealed_restore, log.facts(), log.verifier.replication()).map_err(restore_proof_error)?;
        let evidence = parked_restore_cut(head.value.recorded(), &last_restore.opening, recorded.marker.frame_digest)?;
        rtdb_reclaim_ledger::collection::CollectionRecords::new(&self.database.store)
            .raise_held_answer_floor(self.database.options.database, recorded.restore.at).await?;
        let image = ColdImage::of_cold_head(&head.value).ok_or_else(invalid_restore)?;
        let stored = rtdb_fold_persisted::durable_roots::publication::put_cold(self.database.store.as_ref(), log.database(), epoch.epoch.0, &image).await?;
        self.database.flush_read().register_parked_root(epoch, head, admission, stored).await?;
        if log.scoped_heads.is_some() {
            log.expose_restore(scope.retry_digest, head, evidence, Some(&last_restore)).await?;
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

    /// Installs `cold` with no writer seated, holding the family erases it still owes so that every read masks them.
    async fn install_cold(&mut self, cold: &ColdRoot) -> Result<()> {
        let observed = self.database.db_log.observe();
        let state = Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, cold).await?;
        self.database.hold_birth_erases(cold)?;
        self.database.install_committed(state, observed).await?;
        Ok(())
    }
}

const RESTORE_RECEIPT_FORMAT: &[u8] = b"RTDB-RESTORED\x05";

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
    /// Whether both are evidence of one restore record. Their batch seals may differ only in the commit that signed them.
    pub(super) fn witnesses_record_of(&self, other: &Self) -> bool {
        let batch = |recorded: &Self| {
            let witness = WriterSeal::decode(&recorded.marker.sealed)?;
            let seal = witness.seal?;
            Some((witness.genesis, seal.previous_last, seal.last, seal.previous, seal.chain, seal.plain_root))
        };
        self.restore == other.restore && self.marker.frame_digest == other.marker.frame_digest
            && batch(self).is_some_and(|kept| batch(other) == Some(kept))
    }

    fn encode(&self) -> Result<bytes::Bytes> {
        let mut bytes = RESTORE_RECEIPT_FORMAT.to_vec();
        ciborium::into_writer(self, &mut bytes).map_err(|_| invalid_restore())?;
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8], database: Uuid, retry: [u8; 32], facts: &dyn rtdb_history::frame_facts::FrameFacts,
        replication: logkeeper_contract::Replication,
    ) -> Result<Self> {
        let bytes = bytes.strip_prefix(RESTORE_RECEIPT_FORMAT).ok_or_else(invalid_restore)?;
        let mut input = bytes;
        let recorded: Self = ciborium::from_reader(&mut input).map_err(|_| invalid_restore())?;
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        let seal = WriterSeal::decode(&recorded.marker.sealed).ok_or_else(invalid_restore)?;
        let sealed_restore = rtdb_log::sealed_frame::SealedRestore::decode_with_replication(&recorded.sealed_restore, facts, replication).map_err(restore_proof_error)?;
        let at = sealed_restore.marker_position();
        let expected_cap_time = (recorded.restore.position > 0).then_some(scope.cut_time_micros).flatten();
        if !input.is_empty() || scope.database != database.into_bytes() || scope.retry_digest != retry
            || rtdb_log::log_address::database(&seal.genesis.db) != database || seal.genesis.base != at
            || next(Lsn(recorded.restore.through)).map_err(|_| invalid_restore())? != at
            || sealed_restore.sealed != seal || sealed_restore.frame.opening.header.digest() != recorded.marker.frame_digest
            || !seal.seal.is_some_and(|batch| batch.last == at)
            || sealed_restore.marker_version().0 != recorded.restore.at
            || sealed_restore.cap_position().0 != recorded.restore.position
            || sealed_restore.cap_time_micros() != expected_cap_time
            || sealed_restore.restore_time_micros() != recorded.restore.marker_commit.map(|time| time.0)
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

/// A saved private receipt and a recovered marker must answer the
/// same request before either can publish a successor.
fn matches_restore(scope: &RestoreScopeChange, to: TerminalCut, position: u64, bound: &RestoreScopeChange) -> bool {
    position == to.position && bound.database == scope.database && bound.retry_digest == scope.retry_digest
        && bound.predecessor_epoch == scope.predecessor_epoch && bound.successor_epoch == scope.successor_epoch
        && bound.pool == scope.pool && bound.cell == scope.cell
        && to.time_micros.is_none_or(|time| Some(time) == bound.cut_time_micros)
        && scope.kept_database.is_none_or(|kept| Some(kept) == bound.kept_database)
}

fn successor_epoch(version: HeadVersion) -> Result<u64> {
    version.0.checked_add(1).ok_or_else(invalid_restore)
}

fn assign_restore_commit(previous: Option<Timestamp>, observed: Timestamp) -> Result<Timestamp> {
    use rtdb_tx::system_time::{TimeReq, assign, time_refusal};

    assign(None, previous.map(|time| time.0), TimeReq::Observed(observed.0))
        .map(Timestamp).map_err(time_refusal)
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
        let meta = &self.database.require_prefix()?.transactions.head().meta;
        let root_lsn = meta.birth_root_lsn().map(|root| Lsn(root.0));
        if let Some(predecessor) = meta.succeeds_loss() {
            let floor = self.loss_floor(log, observed, predecessor, root_lsn.unwrap_or(Lsn(0))).await?;
            return Ok((floor, Some(RestoreCutProof::DeclaredLoss)));
        }
        let Some(root_lsn) = root_lsn else { return Ok((floor, None)); };
        if self.unwoken_birth(observed, root_lsn)? {
            let version = meta.inherited_birth_version().ok_or_else(invalid_restore)?;
            return self.unwoken_fork_floor(observed, version).await;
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

    fn unwoken_birth(&self, observed: &HeadObservation, root_lsn: Lsn) -> Result<bool> {
        let state = self.database.require_prefix()?;
        Ok(matches!(
            observed.head.value,
            Head::Cold(logkeeper_contract::ColdImage {
                basis: logkeeper_contract::RootBasis::Fork { .. }
                    | logkeeper_contract::RootBasis::Lost { .. }
                    | logkeeper_contract::RootBasis::Empty,
                ..
            })
        ) && observed.head.value.recorded() == root_lsn && state.head == root_lsn)
    }

    async fn unwoken_fork_floor(&self, observed: &HeadObservation, version: Version) -> Result<(RestorableFloor, Option<RestoreCutProof>)> {
        use rtdb_fold_persisted::durable_roots::{ForkCut, retained::RegisteredForkBirth};

        let image = ColdImage::of_cold_head(&observed.head.value).ok_or_else(invalid_restore)?;
        let birth = RegisteredForkBirth::current(self.database.store.as_ref(), self.database.options.database).await?
            .ok_or_else(birth_evidence_missing)?;
        if birth.image() != &image || matches!(birth.fork().cut, ForkCut::DeclaredLoss { .. }) {
            return Err(invalid_restore());
        }
        let (opened, selected) = rtdb_fold_persisted::catalog::roots::open_fork_birth(&birth, &self.database.catalogs).await?;
        let installed = &self.database.require_prefix()?.transactions.head().meta;
        if selected.basis.version() != version || opened.meta.birth_edge() != installed.birth_edge()
            || opened.meta.lineage_id() != installed.lineage_id()
        {
            return Err(invalid_restore());
        }
        let time_micros = (selected.system_time != Timestamp::MIN).then_some(selected.system_time.0);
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
                if let Some(cut) = fork.import_cut() {
                    let cold = rtdb_fold_persisted::durable_roots::birth_object(
                        self.database.store.as_ref(), self.database.options.database,
                    ).await?.ok_or_else(birth_evidence_missing)?;
                    let ColdRoot::Imported(imported) = cold.decode()? else { return Err(invalid_restore()) };
                    let genesis = &birth.witness.genesis;
                    if !cut.agrees(
                        logkeeper_contract::root_digest(&cold.root), log.database().into_bytes(),
                        imported.predecessor().into_bytes(), imported.birth_version().0, imported.root_publish.t_through.0,
                    ) || fork.open_import(genesis.base.0, birth.frame.opening.header.coordinates()?).is_none()
                        || (imported.lost.is_none() && (imported.owner != log.database()
                            || !matches!(cold.basis, logkeeper_contract::RootBasis::Empty)
                            || !matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty)))
                    {
                        return Err(invalid_restore());
                    }
                } else if self.database.require_prefix()?.transactions.head().meta.inherited_birth_version() != Some(point.cut.basis.version()) {
                    return Err(invalid_restore());
                }
                RestorableFloor { position: point.cut.basis.version.0, time_micros: point.time_micros() }
            }
        })
    }

    /// The version this database's own history begins at: the cut its fork parent's history was selected at, or a
    /// regional replacement's certified cut, which its `Imported` birth root names in place of an ancestor.
    async fn birth_version(&self) -> Result<Option<Version>> {
        if let Some(inherited) = self.database.require_prefix()?.transactions.head().meta.inherited_birth_version() {
            return Ok(Some(inherited));
        }
        let birth = rtdb_fold_persisted::durable_roots::birth_object(self.database.store.as_ref(), self.database.options.database).await?;
        Ok(match birth.map(|image| image.decode()).transpose()? {
            Some(ColdRoot::Imported(imported)) => Some(imported.birth_version()),
            _ => None,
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
        use rtdb_reclaim_ledger::seal_archive::Archive;
        let options = &self.database.options;
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.replication());
        if let Some(birth) = rtdb_fold_persisted::history::evidence::archived_birth(&archive, |_| true).await? {
            return Ok(birth);
        }
        // The first child frame follows the predecessor root's physical position.
        let at = next(root_lsn)?;
        if at > self.database.require_prefix()?.head {
            return Err(birth_evidence_missing());
        }
        let frame = log.observed_frame(observed, at).await?
            .into_option_or_loss()?
            .ok_or_else(birth_evidence_missing)?;
        SealedBirth::from_frame(frame)
    }

    /// Resolves an administrative TIME on the same surviving version line used by reads and forks.
    pub async fn resolve_restore_time(&self, log: &DatabaseLog, observed: &HeadObservation, time: Timestamp) -> Result<TerminalCut> {
        let (floor, _) = self.restore_floor(log, observed).await?;
        let opened = self.open_restore_basis(observed, floor, BasisRequest::AsOf(time)).await?;
        Ok(TerminalCut { position: opened.cut().position(), time_micros: opened.recorded_time().map(|time| time.0) })
    }

    async fn open_restore_basis(
        &self, observed: &HeadObservation, floor: RestorableFloor, request: BasisRequest,
    ) -> Result<rtdb_history::basis::OpenedBasis<()>> {
        let state = self.database.require_prefix()?;
        let head = state.transactions.head();
        let frontier = self.unwoken_version()?.map_or_else(|| state.stream.version(state.head), Ok)?;
        let basis = if matches!(observed.head.value, Head::Cold(..))
            && observed.cut.frame_digest.is_some()
            && self.unwoken_version()?.is_none()
        {
            BasisHead::Recorded { version: frontier, time: observed.cut.time_micros.map(Timestamp) }
        } else {
            BasisHead::Applied(frontier)
        };
        let floor_time = floor.time_micros.map(Timestamp);
        let inherited = self.birth_version().await?.filter(|version| version.0 == floor.position)
            .map(|version| (version, floor_time));
        open_basis(head, &self.database.buffers, basis, request, Version(floor.position),
            floor_time.unwrap_or(Timestamp::MIN), inherited, ()).await
    }

    fn unwoken_version(&self) -> Result<Option<Version>> {
        let state = self.database.require_prefix()?;
        let meta = &state.transactions.head().meta;
        Ok(match meta.birth_root_lsn() {
            Some(root_lsn) if state.head == Lsn(root_lsn.0) => meta.inherited_birth_version(),
            _ => None,
        })
    }

    pub fn at_restore_head(&self, version: Version) -> Result<bool> {
        let state = self.database.require_prefix()?;
        Ok(self.unwoken_version()?.map_or_else(|| state.stream.version(state.head), Ok).is_ok_and(|head| version >= head))
    }

    pub async fn exact_restore_cut(&self, log: &DatabaseLog, to: TerminalCut) -> Result<(Option<Timestamp>, Option<RestoreCutProof>)> {
        let state = self.database.require_prefix()?;
        let head = state.transactions.head();
        let target = Version(to.position);
        let position = target.0;
        let frontier = if let Some(inherited) = self.unwoken_version()? {
            inherited
        } else {
            head.cut().basis.version().max(state.stream.version(state.head)?)
        };
        if target > frontier {
            return Err(unsealable_restore_cut());
        }
        let observed = log.observe_head().await.map_err(log_anomaly)?;
        let (floor, inherited) = self.restore_floor(log, &observed).await?;
        let opened = self.open_restore_basis(&observed, floor, BasisRequest::Exact(target)).await?;
        rtdb_erase_ledger::retirement::require_lineage_basis(
            self.database.store.as_ref(), &self.database.options.domain, self.database.options.database, position,
        ).await?;
        let at_birth = self.birth_version().await?.is_some_and(|inherited| target <= inherited);
        let at_inherited_floor = position == floor.position && (at_birth || inherited.is_some());
        let time = opened.recorded_time();
        if to.time_micros.is_some_and(|asked| time != Some(Timestamp(asked))) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_CUT, "The restore cut's time disagrees with its recorded time"));
        }
        let proof = if let Some(proof) = inherited.filter(|_| at_inherited_floor) {
            Some(proof)
        } else if position == 0 && !at_birth {
            Some(RestoreCutProof::Genesis)
        } else if at_inherited_floor && self.at_restore_head(target)? {
            None
        } else if at_birth && !at_inherited_floor {
            return Err(unsealable_restore_cut());
        } else if at_birth {
            return Err(missing_restore_evidence());
        } else {
            let view = self.database.write_view();
            let cut = rtdb_value::coord::Cut::new(log.database().into_bytes(), target.0);
            let evidence = view.original_home_frame(cut, view.cut_lsn(target)?, HomeFrameLookup::Parked(log), None).await?
                .ok_or_else(|| Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The committed restore cut's seal is pending"))?;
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
            .map(|bytes| RecordedRestore::decode(
                &bytes, options.database, retry, self.database.db_log.facts(), self.database.db_log.replication(),
            )).transpose()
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
        surviving_data_time(self.database.require_prefix()?.transactions.head(), &self.database.buffers, version).await
    }

    /// The head's last restore, from its fold.
    pub fn last_restored(&self) -> Result<Option<Restored>> {
        let meta = &self.database.require_prefix()?.transactions.head().meta;
        Ok(meta.restores().last().map(|restore| Restored {
            cap: restore.cap, at: restore.through, root: restore.root,
        }))
    }
}

fn unsealable_restore_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The restore cut identifies no committed frame")
}

fn missing_restore_evidence() -> Anomaly {
    Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The restore cut's evidence is unavailable")
}


fn unrooted_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_UNROOTED, "A rewind needs a published root")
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
        assert_eq!(RecordedRestore::decode(
            legacy, Uuid::from_u128(1), [2; 32], &rtdb_history::frame_facts::AlignedFacts, logkeeper_contract::Replication::Standard,
        ).unwrap_err().code.name, "rtdb/restore-evidence");
    }

    #[test]
    fn restore_receipt_refuses_format_v3_without_sealed_restore_opening() {
        let legacy = b"RTDB-RESTORED\x03\xa0";
        assert_eq!(RecordedRestore::decode(
            legacy, Uuid::from_u128(1), [2; 32], &rtdb_history::frame_facts::AlignedFacts, logkeeper_contract::Replication::Standard,
        ).unwrap_err().code.name, "rtdb/restore-evidence");
    }
}

/// A rewind's frame, a G3 restore record: it touches every unit (§2.10-H.1.1).
struct Rewind;

impl rtdb_lineage::lineage::hold_fence::FrameClass for Rewind {
    fn gated(&self) -> Result<Option<rtdb_lineage::lineage::hold_fence::GatedFrame>> {
        Ok(Some(rtdb_lineage::lineage::hold_fence::GatedFrame::Restore))
    }
}

/// The gate ticket of a rewind sent at `at`: refused `ErasureFenced` while any instance applies to this member.
async fn rewind_ticket(
    gate: &rtdb_lineage::lineage::hold_fence::HoldGate, at: Lsn,
) -> Result<rtdb_lineage::lineage::hold_fence::GateTicket> {
    use rtdb_lineage::{lineage::hold_fence::GateCheck, lineage::hold_fence::HoldGate};
    match gate.check(&HoldGate::classify([Rewind])?, |_, _| None, at).await? {
        GateCheck::Admitted(ticket) => Ok(ticket),
        GateCheck::Exempt => unreachable!("a rewind is a gated restore record"),
    }
}
