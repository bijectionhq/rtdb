//! Restoring a database in place (SPEC §5.9).
//!
//! A restore is an operation on the same database id: its log, its vault and its descendants go on, and the
//! history after the restore's time reads as never written from the `Restored` record on.
//! A restore cannot be undone. The control plane keeps the undone head by forking it before the restore.
//!
//! Only the writer of the database restores it, by one record in its own log. A parked or suspended database gets a writer for
//! this act alone. So the log decides whether a restore happened: what the writer still owes behind the record is settled by
//! this writer, or by whichever one opens next.

use std::convert::Infallible;
use std::sync::Arc;

use rtdb_effects::plan::{drive, lent};
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, retained::RegisteredRetainedRoot};
use rtdb_fold_persisted::history::Restore;
use rtdb_fold_persisted::persisted::{
    BasisHead, BasisRequest, batch_written_at, first_surviving_version_at_or_after, open_basis, retention_version_at, surviving_data_time,
};
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_frame_evidence::{frame_header::RestoredRecordOpening, stored_frame::StoredFrame};
use rtdb_history::lineage::{ForkedBirth, restore::{ExactRestoreCut, RestoreCutProof, RestoreScopeChange, RestoredCutSeal}};
use rtdb_log::{CommittedPacket, MutationError, RtdbLog, StorageRefusal};
use rtdb_reclaim_ledger::receipt_seals::{self, KeptRestore};
use crate::restore_plan::{admit_step, evidence_step, floor_step, judge_step, order_step, plan_step, port_step, record_step, restore_step, rewind_run};
use crate::restore_plan::floor_step::{FloorSource, LossBirth, LossRoot};
use crate::restore_plan::judge_step::{CutEvidence, CutFacts};
use crate::restore_plan::order_step::RestoreOrder;
use rtdb_storage_encoding::coord::{Lsn, TerminalCut, Version};
use rtdb_tx::replay::Committed;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer_retention::standing::CommittedRestore;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{AppendAuthority, cut_evidence::{BIRTH, forked}, flush::ROOT_ATTEMPTS, fork::{ForkHistory, Forks}};
use crate::errors::birth_evidence_missing;

#[path = "restore_evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_evidence_step;
use restore_evidence_step as step;

pub use crate::errors::BIRTH_EVIDENCE_MISSING;

/// How long an answer lasts after the commit that replaced its cut. A receipt answers a repeat for as long.
const ANSWER_LIFETIME: std::time::Duration = rtdb_domain::retry_identity::RECEIPT_RETENTION;

/// What [`Forks::restore_to`] did: the time the database now reads as of, the root published through `at`
/// that the restore started from, whose top-page digest is `root`. A restore at the head's own time changes nothing and
/// reports that time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub cap: Timestamp,
    pub at: u64,
    pub root: [u8; 32],
}

impl super::WriterCore {
    /// Finishes what the newest restore and the last floor raise of this log owe outside it, when the writer that appended
    /// them stopped, or failed, first. Every part may run again.
    pub(super) async fn settle_last_restore(&self, writer_epoch: AppendAuthority) -> Result<()> {
        self.settle_restore(writer_epoch, None).await?;
        self.end_unreadable_answers().await
    }

    /// The newest restore that this database's own log records, and where. A child holds none of its parent's.
    fn own_last_restore(&self) -> Result<Option<(Lsn, Restore)>> {
        let state = self.require_prefix()?;
        let Some(restore) = state.transactions.head().meta.restores().last() else { return Ok(None) };
        let version = Version(restore.at);
        if !step::own_marker(version.0, state.stream.version(BIRTH)?.0) { return Ok(None); }
        Ok(Some((state.stream.own_lsn(version)?, restore.clone())))
    }

    /// Keeps the evidence of the newest restore, and then puts it on the cell's record. The record follows from the log alone,
    /// so it is written also while the evidence is still to come.
    async fn settle_restore(&self, writer_epoch: AppendAuthority, opening: Option<RestoredRecordOpening>) -> Result<()> {
        let Some((at, restore)) = self.own_last_restore()? else { return Ok(()) };
        if !self.keep_restore(writer_epoch, at, &restore, opening).await? { self.archive_feed(writer_epoch).report_gap(at); }
        match &restore.scope_change {
            Some(scope) => self.record_restore(at, &restore, scope).await,
            None => Ok(()),
        }
    }

    /// Stores the opening of the restore at `at` in the retained index, and the receipt of its order. An interrupted attempt keeps
    /// its bytes. `false` where the packet that committed the record is neither in memory nor in the archive.
    async fn keep_restore(
        &self, writer_epoch: AppendAuthority, at: Lsn, restore: &Restore, opening: Option<RestoredRecordOpening>,
    ) -> Result<bool> {
        let (domain, database, log) = (&self.options.domain, self.options.database, self.log().as_ref());
        let retry = restore.scope_change.as_ref().map(|scope| scope.retry_digest);
        let kept = receipt_seals::restore_opening(self.store.as_ref(), domain, database, at, log).await?;
        if kept.is_some() && self.has_receipt(retry).await? { return Ok(true); }
        let Some(kept) = self.restore_to_keep(at, kept, opening).await? else { return Ok(false) };
        let publication = self.flush_read().publications_under(writer_epoch)?.publication();
        let kept = receipt_seals::keep_restore_opening(publication.store.as_ref(), domain, database, kept, log).await?;
        self.keep_receipt(publication.store.as_ref(), retry, restore, &kept).await?;
        publication.keys.publish().await?;
        Ok(true)
    }

    /// What is kept of the restore at `at`: what an earlier attempt kept, or else the packet that committed the record with its
    /// opening. `None` where that packet is neither in memory nor in the archive.
    async fn restore_to_keep(
        &self, at: Lsn, kept: Option<KeptRestore>, opening: Option<RestoredRecordOpening>,
    ) -> Result<Option<KeptRestore>> {
        if kept.is_some() { return Ok(kept); }
        let Some(packet) = self.write_view().applied_packet(at).await? else { return Ok(None) };
        let opening = match opening {
            Some(opening) => opening,
            None => self.db_log.codec().open_restore_opening(at, packet.frame(at).ok_or_else(invalid_restore)?).await?
                .ok_or_else(invalid_restore)?,
        };
        Ok(Some(KeptRestore { packet, opening }))
    }

    /// Records the receipt of a restore that the control plane ordered. One that was asked for by time has none.
    async fn keep_receipt(
        &self, store: &rtdb_unit_store::unit_store::UnitStore, retry: Option<[u8; 32]>, restore: &Restore, kept: &KeptRestore,
    ) -> Result<()> {
        let Some(retry) = retry else { return Ok(()) };
        let receipt = RecordedRestore::of(restore.clone(), kept)?.encode()?;
        receipt_seals::record_restore(store, &self.options.domain, self.options.database, &retry, receipt).await
    }

    /// Whether the order under `retry` has its receipt. A restore without an order owes none.
    async fn has_receipt(&self, retry: Option<[u8; 32]>) -> Result<bool> {
        let Some(retry) = retry else { return Ok(true) };
        Ok(receipt_seals::restore(self.store.as_ref(), &self.options.domain, self.options.database, &retry).await?.is_some())
    }

    /// Puts the restore at `at` on the cell's record, which ends the suspension that it rests on.
    async fn record_restore(&self, at: Lsn, restore: &Restore, scope: &RestoreScopeChange) -> Result<()> {
        let committed = CommittedRestore {
            retry: scope.retry_digest,
            target: TerminalCut { position: restore.position, time_micros: scope.cut_time_micros },
            source_through: Lsn(step::source_end(at.0).ok_or_else(invalid_restore)?),
            frame: at,
        };
        let rounds = 0..ROOT_ATTEMPTS;
        for _ in rounds {
            if self.record_committed(committed).await? { return Ok(()); }
        }
        Err(StorageRefusal::Changed.anomaly())
    }

    /// Puts `committed` on the cell's record, unless it stands there. Answers `false` where another step changed the record first.
    async fn record_committed(&self, committed: CommittedRestore) -> Result<bool> {
        let standing = self.standing().await?;
        if step::already_recorded(standing.restore.committed.map(|held| held.frame.0), committed.frame.0) { return Ok(true); }
        match self.options.standings.record_restore(self.options.database, standing.revision, committed).await {
            Ok(_) => Ok(true),
            Err(MutationError::Refused(StorageRefusal::Changed)) => Ok(false),
            Err(error) => Err(error.anomaly()),
        }
    }

    /// Ends the answers held for a reader at a cut the log has since undone, or raised its floor past.
    pub(super) async fn end_unreadable_answers(&self) -> Result<()> {
        let meta = Arc::clone(&self.require_prefix()?.transactions.head().meta);
        let restored = meta.newest_incarnation();
        let raised = match meta.raised_floor() {
            Some(raised) => record_step::first_kept(raised.position, self.floor_in_force().await?.position),
            None => 0,
        };
        let floor = plan_step::unreadable_answer_floor(restored, raised);
        if !restore_step::ends_answers(floor) { return Ok(()); }
        self.raise_answer_floor(floor).await
    }

    /// Ends the answers held at a cut that the history floor `in_force` has passed and that this head refuses to read.
    ///
    /// The floor in force can lead the head's read floor, and a guard is judged at the read floor. An answer that ended
    /// between the two could make a repeat refuse while an earlier send of the same request still applies. So an answer
    /// ends only when the judge already refuses its cut, and the read floor never falls: once a repeat is refused, no
    /// other send of that request applies either. A recorded request is answered from its receipt, which needs no answer.
    pub(super) async fn end_passed_answers(&self, in_force: u64) -> Result<()> {
        let head = self.require_prefix()?.transactions.head().clone();
        let readable = head.catalog().fold().read_floor();
        if !plan_step::passed_answers_due(in_force, readable == Timestamp::MIN) { return Ok(()); }
        let first = first_surviving_version_at_or_after(&head, &self.buffers, readable).await?
            .unwrap_or(head.cut().basis.version());
        self.raise_answer_floor(record_step::first_kept(in_force, first.0)).await
    }

    /// Ends the answers held at a cut that a commit replaced more than [`ANSWER_LIFETIME`] ago, by the keepers' time. An
    /// answer that was read at the head lasts at least that long, however old the head was, because only the batch after a
    /// cut can end it. A control record has no time of its own and ends none.
    pub(super) async fn end_lapsed_answers(&self) -> Result<()> {
        let now = self.keeper_time().await?.lower().timestamp();
        let lapsed = now.before_at_the_earliest(ANSWER_LIFETIME.as_micros() as u64);
        let head = self.require_prefix()?.transactions.head().clone();
        let current = retention_version_at(&head, &self.buffers, lapsed).await?;
        let time = surviving_data_time(&head, &self.buffers, current).await?.map(|time| time.0);
        let Some(time) = record_step::lapsed(time, lapsed.0).map(Timestamp) else { return Ok(()) };
        self.raise_answer_floor(record_step::first_kept(
            batch_written_at(&head, &self.buffers, time).await?.0, current.0,
        )).await
    }

    /// Judges no guard with an answer below `floor` from here on, and then ends those answers. In the other order a repeat
    /// could find its answer gone while an earlier send still commits with it.
    pub(in crate::pipeline) async fn raise_answer_floor(&self, floor: u64) -> Result<()> {
        self.answer_floor.raise(floor);
        rtdb_reclaim_ledger::collection::CollectionRecords::new(&self.store)
            .raise_held_answer_floor(self.options.database, floor).await
    }

    /// Finishes a restore whose record this writer just made durable, through the steps a starting or recovering writer
    /// takes for an interrupted one.
    async fn finish_restore(&mut self, writer_epoch: AppendAuthority, opening: Option<RestoredRecordOpening>) -> Result<()> {
        self.settle_restore(writer_epoch, opening).await?;
        self.end_unreadable_answers().await?;
        self.flush_read().register_roots(writer_epoch, None).await?;
        self.bound_reclaim.restart();
        self.bound_seed.restart();
        self.open_automatic_expiry().await
    }
}

/// What a restore goes back to.
enum Order {
    /// The state as of this system time.
    AsOf(Timestamp),
    /// The exact cut that the control plane ordered, under the scope that its record carries.
    Cut { to: TerminalCut, scope: RestoreScopeChange },
}

impl Order {
    /// The scope that the record carries, with the time and the proof of the cut that was judged.
    fn scope_change(self, recorded: Option<Timestamp>, proof: Option<RestoreCutProof>) -> Result<Option<RestoreScopeChange>> {
        match self {
            Self::AsOf(_) => Ok(None),
            Self::Cut { scope, .. } => Ok(Some(RestoreScopeChange {
                cut_time_micros: recorded.map(|time| time.0), proof: Some(proof.ok_or_else(invalid_restore)?), ..scope
            })),
        }
    }
}

/// The last position that the restored history takes from the log: the one before the record of an ordered restore, and the
/// end of the root where the restore was asked for by time.
fn restored_through(ordered: bool, at: Lsn, root: Lsn) -> Result<u64> {
    if ordered { step::source_end(at.0).ok_or_else(invalid_restore) } else { Ok(root.0) }
}

/// How a restore ended that was not refused.
enum Rewound {
    /// The database already reads as the order asks, and nothing was appended.
    Unchanged,
    Recorded(Restore),
}

impl Forks<'_> {
    /// Restores this database in place to system time `time` in its restorable range.
    ///
    /// The writer flushes and publishes its head and then appends `Restored`: from that record on, every batch after
    /// `time` reads as never written, at the head and in any as-of read between `time` and the restore, and writes go
    /// on above it. Erases are never undone, and its erase job keeps reaching its descendants.
    /// It is an append under the writer's own turn: a writer that lost its log is refused before any effect, and it holds the
    /// database for the whole restore, so no write interleaves with it.
    /// Refuses `rtdb/history-window` below [`ForkHistory::restorable_range`] and `rtdb/restore-unflushed`
    /// (Busy) when rows remain above the flushed head.
    ///
    /// The call takes no retry key, so a repeated call is a second restore. Where `time` is the recorded time of the first
    /// cap, it writes a second marker and takes back every write made since the first. At a later time below the first
    /// marker it is refused `cut-undone`. A caller that does not know how its call ended reads the newest restore first.
    pub async fn restore_to(&mut self, time: Timestamp) -> Result<Restored> {
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        // §2.10-H.19 G10, U13: the restore holds `HOLD(lineage)` from before its first read to after its last write.
        let party = self.database.take_restore_hold_party().await?;
        let restored = Box::pin(self.rewind(Order::AsOf(time))).await;
        party.release().await;
        match restored? {
            Rewound::Recorded(restore) => Ok(Restored { cap: restore.cap, at: restore.through, root: restore.root }),
            Rewound::Unchanged => {
                let (registered, _) = self.local_retained_root(None).await?;
                let (at, root) = registered.identity();
                Ok(Restored { cap: time, at: at.0, root })
            }
        }
    }

    /// Restores this database in place to the exact cut `to`, as the order in `scope` asks. The writer needs no more than an
    /// erase-only grant, since the order itself was admitted. A repeat under the same retry digest answers the restore that the
    /// first one recorded.
    ///
    /// Every order gets a record, one for the head too: whoever asked reads the end of the order from the log. A refusal that may
    /// have applied by [`Anomaly::effect`] is the only one that can leave the record of this restore.
    pub async fn restore_cut(&mut self, to: TerminalCut, scope: RestoreScopeChange) -> Result<RecordedRestore> {
        self.require_own_scope(&scope)?;
        let retry = scope.retry_digest;
        if let Some(recorded) = self.database.fork_history().recorded_restore(retry).await? {
            return if recorded.answers(to) { Ok(recorded) } else { Err(invalid_restore().with_prior_use_unknown()) };
        }
        let party = self.database.take_restore_hold_party().await?;
        let restored = Box::pin(self.rewind(Order::Cut { to, scope })).await;
        party.release().await;
        match restored? {
            Rewound::Recorded(_) => self.database.fork_history().recorded_restore(retry).await
                .and_then(|recorded| recorded.ok_or_else(invalid_restore)).map_err(Anomaly::with_prior_use_unknown),
            Rewound::Unchanged => Err(invalid_restore()),
        }
    }

    /// Refuses an order that names another database or place.
    fn require_own_scope(&self, scope: &RestoreScopeChange) -> Result<()> {
        let (database, place) = (self.database.options.database, &self.database.options.place);
        if plan_step::private_scope_valid(
            scope.database == database.into_bytes(), scope.pool == place.pool.name.as_str(), scope.cell == place.cell.as_str(),
        ) {
            return Ok(());
        }
        Err(invalid_restore())
    }

    async fn prepare_rewind(&mut self, order: &Order) -> Result<AppendAuthority> {
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        if let Order::Cut { to, .. } = order && self.database.fork_history().at_restore_head(Version(to.position))? {
            // A marker goes back below the head, so the head has to stand above the ordered cut.
            self.database.writes().append_control(writer_epoch, rtdb_format_keys::log_record::ContinuingRecord::Beacon).await?;
        }
        Ok(writer_epoch)
    }

    /// Appends the record of the restore that `order` asks for, and finishes it.
    async fn rewind(&mut self, order: Order) -> Result<Rewound> {
        let writer_epoch = self.prepare_rewind(&order).await?;
        let port = RewindPort { forks: &mut *self, order: &order, pin: None, recorded: None, proof: None, point: None };
        let (found, port) = port.run().await?;
        // The pin holds the restored cut until the record is durable, so compaction, a floor raise and a trim honour it.
        let RewindPort { pin: _restore_pin, point, proof, recorded, .. } = port;
        let (position, at_lsn) = match found {
            rewind_run::Point::Unchanged => return Ok(Rewound::Unchanged),
            rewind_run::Point::Back { position, at } => (position, Lsn(at)),
        };
        let point = point.ok_or_else(invalid_restore)?;
        let scope_change = order.scope_change(recorded, proof)?;
        let at_version = self.database.require_prefix()?.stream.version(at_lsn)?;
        let (time, stored_census, restore) = {
            let previous = self.database.seat.phase.writer().ok_or_else(rtdb_log::errors::no_writer)?.pipeline.grant_predecessor_time();
            let time = assign_restore_commit(previous, self.database.census_moment().await?)?;
            let (through, root) = point.registered.identity();
            let through = restored_through(scope_change.is_some(), at_lsn, through)?;
            let restore = Restore {
                position, cap: point.cap, marker_commit: Some(time), at: at_version.0, through, root, scope_change,
                previous_marker: point.head.meta.last_restore_marker().map(|version| version.0),
            };
            let census = self.database.erasure().masked(&point.head)?
                .census_at_restore(&restore, time, &self.database.buffers, &self.database.options.memory).await?;
            (time, self.database.persist_census_snapshot(writer_epoch, at_lsn, &census).await?, restore)
        };
        let sections = self.awake_sections(writer_epoch, at_lsn, &restore, time, &stored_census).await?;
        self.arm_restored_maintenance(Version(restore.position), restore.cap).await?;
        let opening = self.database.writes().append_restore(writer_epoch, sections).await?;
        self.claim_restore_census(at_version, &stored_census).await;
        self.settle_awake_restore(writer_epoch, opening).await?;
        Ok(Rewound::Recorded(restore))
    }

    /// The sections of the record of an awake `restore`: what it undoes, the census over it and the staged rows that it lets go.
    async fn awake_sections(
        &self, writer_epoch: AppendAuthority, at_lsn: Lsn, restore: &Restore, time: Timestamp, stored_census: &super::StoredCensus,
    ) -> Result<rtdb_history::Entry> {
        let (position, at_version) = (restore.position, Version(restore.at));
        let restored_section = rtdb_history::lineage::Restored {
            cap: restore.cap.0, position: Version(position), at: rtdb_storage_encoding::coord::Lsn(restore.through), root: restore.root,
            scope_change: restore.scope_change.clone(),
            marker_commit_micros: time.0,
            previous_marker: restore.previous_marker.map(Version),
        };
        let census_section = rtdb_fold_persisted::sections::CensusSnapshot::base(stored_census.digest);
        let mut sections = vec![
            rtdb_storage_encoding::schema::Framed::encode(&restored_section)?,
            rtdb_storage_encoding::schema::Framed::encode(&census_section)?,
        ];
        if let Some(edit) = self.database.prepare_restore_staging_release(writer_epoch, at_lsn, at_version.0, position, time).await? {
            sections.push(rtdb_storage_encoding::schema::Framed::encode(&edit)?);
        }
        rtdb_history::Entry::new(sections)
    }

    async fn settle_awake_restore(
        &mut self, writer_epoch: AppendAuthority, restore_opening: Option<RestoredRecordOpening>,
    ) -> Result<()> {
        // The record is durable. A writer that cannot finish it decides nothing more until recovery does.
        if let Err(error) = self.database.finish_restore(writer_epoch, restore_opening).await {
            self.database.writes().recover_unsettled();
            return Err(error.with_prior_use_unknown());
        }
        // Jobs planned at the root before the restore read its files uncapped, so the next root must name the caps.
        if let Err(error) = self.database.flush_writer().publish_catalog(writer_epoch).await {
            tracing::warn!(code = error.code.name, "The publish after a restore did not finish; the next flush publishes the caps");
        }
        Ok(())
    }

    /// Claims the census of a restore. Where that fails the restore goes on, since the claim only keeps the census from reclaim.
    async fn claim_restore_census(&self, version: Version, stored_census: &super::StoredCensus) {
        if let Err(error) = self.database.claim_committed_census(version, stored_census).await {
            tracing::warn!(database = %self.database.options.database, code = error.code.name,
                "Could not claim a restore census at its version");
        }
    }

    /// Arms the end of each index stage that a restore to `position` brings back. A stage that ended above the cap stands
    /// again, and its timer went when it fired. No writer answers a fire before the restore is over, so none ends here in vain.
    async fn arm_restored_maintenance(&self, position: Version, cap: Timestamp) -> Result<()> {
        use rtdb_history::succession::{Succession, Timers, timers};

        let Timers {
            index_stages,
            first_expiry,
            report: _, follow_up: _, // the database already has them
        } = timers(Succession::Restore);
        let options = &self.database.options;
        let Some(reporter) = options.due_reporter.as_deref() else { return Ok(()) };
        let cut = rtdb_storage_encoding::coord::TimedCut {
            basis: rtdb_storage_encoding::coord::Cut::new(options.database.into_bytes(), position.0), system_time: cap,
        };
        let head = self.database.erasure().masked(self.database.require_prefix()?.transactions.head())?;
        if first_expiry { self.arm_first_expiry(reporter, &head, cut).await?; }
        if index_stages { self.arm_index_stages(reporter, &head, cut).await?; }
        Ok(())
    }

    /// Arms the expiry of the first row that the restored head still holds.
    async fn arm_first_expiry(
        &self, reporter: &dyn rtdb_fold_contract::obligations::DueReporter, head: &super::HeadState, cut: rtdb_storage_encoding::coord::TimedCut,
    ) -> Result<()> {
        if let Some(expiry) = self.database.expiry_page_at(head, cut, i64::MAX, None).await?.first() {
            reporter.arm_row_expiry(self.database.options.database, expiry.at_micros).await?;
        }
        Ok(())
    }

    /// Arms the activation of every index that the restored head holds in a stage.
    async fn arm_index_stages(
        &self, reporter: &dyn rtdb_fold_contract::obligations::DueReporter, head: &super::HeadState, cut: rtdb_storage_encoding::coord::TimedCut,
    ) -> Result<()> {
        let options = &self.database.options;
        for expiry in rtdb_writer_index::index_stages::standing_index_stages(head, &self.database.buffers, &options.memory, cut).await? {
            reporter.arm_index_activation(options.database, expiry).await?;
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
        let birth = image.opened()?;
        if matches!(birth.root(), ColdRoot::Root(_)) {
            return Err(invalid_restore());
        }
        self.install_cold(&birth).await
    }

    async fn install_registered_root(
        &mut self, registered: RegisteredRetainedRoot, image: &ColdImage,
    ) -> Result<rtdb_fold_persisted::durable_roots::RootRef> {
        let root = registered.bind(image)?;
        self.install_cold(&image.opened()?).await?;
        Ok(root)
    }

    /// Installs `cold` with no writer seated, holding the family erases it still owes so that every read masks them.
    async fn install_cold(&mut self, cold: &rtdb_fold_persisted::durable_roots::Opened<ColdRoot>) -> Result<()> {
        let state = Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, cold).await?;
        self.database.hold_birth_erases(cold.root())?;
        self.database.install_committed(state);
        Ok(())
    }
}

/// The receipt of a restore as the bucket holds it.
const RESTORE_RECEIPT_FORMAT: &[u8] = b"RTDB-RESTORED\x07";

fn given_up_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_GIVEN_UP,
        "This restore was refused for good. It undid nothing and never will. A new restore needs a new key")
}

/// A committed restore with the evidence of its record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedRestore {
    pub restore: Restore,
    /// The digest of the marker's header, and the packet that committed the marker.
    pub marker: RestoredCutSeal,
    /// The opening of what the marker's header commits to.
    pub sealed_restore: Vec<u8>,
}

impl RecordedRestore {
    fn of(restore: Restore, kept: &KeptRestore) -> Result<Self> {
        let marker = kept.packet.frame(kept.marker_position()).ok_or_else(invalid_restore)?;
        let marker = packet_seal(StoredFrame::decode(&marker.body)?.opening.header.digest(), &kept.packet)?;
        Ok(Self { restore, marker, sealed_restore: kept.opening.encode()?.to_vec() })
    }

    /// Where the record of the restore stands in the log.
    pub fn marker_position(&self) -> Result<Lsn> {
        Ok(RestoredRecordOpening::decode(&self.sealed_restore)?.fields.marker_position)
    }

    /// Whether this restore went back to `to`.
    fn answers(&self, to: TerminalCut) -> bool {
        let agrees = self.restore.scope_change.as_ref()
            .is_some_and(|scope| plan_step::cut_time_agrees(to.time_micros, scope.cut_time_micros));
        step::answers_cut(self.restore.position, to.position, agrees)
    }

    fn encode(&self) -> Result<bytes::Bytes> {
        let mut bytes = RESTORE_RECEIPT_FORMAT.to_vec();
        ciborium::into_writer(self, &mut bytes).map_err(|_| invalid_restore())?;
        Ok(bytes.into())
    }

    #[cfg(test)]
    pub(super) fn round_trip(&self, database: Uuid, retry: [u8; 32], log: &dyn RtdbLog) -> Result<Self> {
        Self::decode(&self.encode()?, database, retry, log)
    }

    /// Reads the receipt of `retry`, whose evidence `log` has to prove.
    fn decode(bytes: &[u8], database: Uuid, retry: [u8; 32], log: &dyn RtdbLog) -> Result<Self> {
        let bytes = bytes.strip_prefix(RESTORE_RECEIPT_FORMAT).ok_or_else(invalid_restore)?;
        let recorded: Self = rtdb_storage_encoding::cbor_record::decode(bytes).map_err(|_| invalid_restore())?;
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        let packet = CommittedPacket::decode(bytes::Bytes::copy_from_slice(&recorded.marker.sealed)).map_err(|_| invalid_restore())?;
        let kept = KeptRestore { packet, opening: RestoredRecordOpening::decode(&recorded.sealed_restore)? };
        kept.verify(log, database)?;
        let identity = plan_step::receipt_identity_matches(scope.database == database.into_bytes(), scope.retry_digest == retry);
        let same_log = kept.packet.database().uuid() == database;
        let seals_marker = Self::of(recorded.restore.clone(), &kept)?.marker == recorded.marker;
        if !restore_step::is_consistent(identity, same_log, seals_marker, recorded.names_cut(&kept, scope.cut_time_micros)) {
            return Err(invalid_restore());
        }
        let proof = scope.proof.as_ref().ok_or_else(invalid_restore)?;
        rtdb_tx::restore_proof::authenticates_restore(
            proof, scope.database, Version(recorded.restore.position), scope.cut_time_micros, log,
        )?;
        Ok(recorded)
    }

    /// Whether the committed marker names the cut, the times and the restore before it that this receipt names.
    fn names_cut(&self, kept: &KeptRestore, cut_time_micros: Option<i64>) -> bool {
        let (restore, fields) = (&self.restore, &kept.opening.fields);
        step::marker_coordinates(fields.marker_version.0, fields.cap_position.0, restore.at, restore.position)
            && step::source_end(fields.marker_position.0) == Some(restore.through)
            && fields.cap_time_micros == record_step::expected_cap(restore.position, cut_time_micros)
            && fields.restore_time_micros == restore.marker_commit.map(|time| time.0)
            && evidence_step::follows_same(fields.previous_marker.map(|version| version.0), restore.previous_marker)
    }
}

/// Refuses a restore to `position` once the restorable floor stands above it.
fn require_kept_basis(floor: u64, position: u64) -> Result<()> {
    if !judge_step::kept(floor, position) {
        return Err(Anomaly::from_code(
            rtdb_fold_contract::errors::CUT_RETIRED,
            "A concurrent floor raise or trim advanced past the selected restore basis",
        ));
    }
    Ok(())
}

fn assign_restore_commit(previous: Option<Timestamp>, observed: Timestamp) -> Result<Timestamp> {
    use rtdb_tx::system_time::{TimeReq, assign, time_refusal};

    assign(None, previous.map(|time| time.0), TimeReq::Observed(observed.0))
        .map(Timestamp).map_err(time_refusal)
}

fn invalid_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_EVIDENCE, "The restore's record or receipt disagrees with its scope")
}

fn packet_seal(frame_digest: [u8; 32], packet: &CommittedPacket) -> Result<RestoredCutSeal> {
    Ok(RestoredCutSeal { frame_digest, sealed: packet_bytes(packet)? })
}

fn packet_bytes(packet: &CommittedPacket) -> Result<Vec<u8>> {
    Ok(packet.encode().map_err(|_| invalid_restore())?.to_vec())
}

impl ForkHistory<'_> {
    /// The oldest cut that a restore may name, with the proof of it where the history began there.
    pub(super) async fn restore_floor(&self) -> Result<(RestorableFloor, Option<RestoreCutProof>)> {
        let floor = self.database.floor_in_force().await?;
        let meta = &self.database.require_prefix()?.transactions.head().meta;
        let unwoken = self.unwoken_version()?;
        Ok(match floor_step::source(floor.position, meta.succeeds_loss().is_some(), meta.is_forked(), unwoken.is_some()) {
            FloorSource::Head | FloorSource::Beginning => (floor, None),
            FloorSource::Loss => {
                let predecessor = meta.succeeds_loss().ok_or_else(invalid_restore)?;
                (self.loss_floor(predecessor).await?, Some(RestoreCutProof::DeclaredLoss))
            }
            FloorSource::Unwoken => (self.unwoken_fork_floor(unwoken.ok_or_else(invalid_restore)?).await?, None),
            FloorSource::Birth => {
                let (packet, fork) = self.fork_birth().await?;
                let cut = fork.branch().ok_or_else(invalid_restore)?;
                let own = fork.child() == self.database.db_log.database_id();
                let inherited = meta.inherited_birth_version().map(|version| version.0);
                let position = floor_step::birth_floor(own, inherited, cut.cut.basis.version().0).ok_or_else(invalid_restore)?;
                (RestorableFloor { position, time_micros: cut.time_micros() }, Some(RestoreCutProof::ForkBirth(packet_bytes(&packet)?)))
            }
        })
    }

    /// The floor of a fork whose log is still empty: the registered root that it was born on says it.
    async fn unwoken_fork_floor(&self, version: Version) -> Result<RestorableFloor> {
        let (store, database) = (self.database.store.as_ref(), self.database.options.database);
        let birth = rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth::current(store, database).await?.ok_or_else(birth_evidence_missing)?;
        let installed = self.database.log().durable_root(self.database.db_log.database_id()).await.map_err(StorageRefusal::anomaly)?;
        require_birth_root(&birth, installed)?;
        let (opened, selected) = rtdb_fold_persisted::catalog::roots::open_fork_birth(&birth, &self.database.catalogs).await?;
        let installed = &self.database.require_prefix()?.transactions.head().meta;
        let own = opened.meta.birth_edge() == installed.birth_edge() && opened.meta.lineage_id() == installed.lineage_id();
        let position = floor_step::birth_floor(own, Some(version.0), selected.basis.version().0).ok_or_else(invalid_restore)?;
        Ok(RestorableFloor { position, time_micros: record_step::recorded_time(selected.system_time.0) })
    }

    async fn loss_floor(&self, predecessor: [u8; 16]) -> Result<RestorableFloor> {
        let (packet, fork) = self.fork_birth().await?;
        let rtdb_history::lineage::ForkOrigin::SucceedsLoss { lost, start } = fork.origin() else {
            return Err(invalid_restore());
        };
        let point = match start {
            rtdb_history::lineage::LossStart::Empty => None,
            rtdb_history::lineage::LossStart::At(point) => Some(point),
        };
        let signed = LossBirth {
            own: fork.child() == self.database.db_log.database_id(), succeeds: lost.0 == predecessor,
            cut: point.map(|point| point.cut.basis.version.0),
        };
        let root = self.loss_root(&packet, fork, point.is_some()).await?;
        let position = floor_step::loss_floor(signed, root).ok_or_else(invalid_restore)?;
        Ok(RestorableFloor { position, time_micros: point.and_then(|point| point.time_micros()) })
    }

    async fn imported_loss_root(
        &self, birth: &CommittedPacket, fork: ForkedBirth, cut: rtdb_history::lineage::Imported,
    ) -> Result<LossRoot> {
        let database = self.database.options.database;
        let cold = rtdb_fold_persisted::durable_roots::birth_object(self.database.store.as_ref(), database).await?
            .ok_or_else(birth_evidence_missing)?;
        let ColdRoot::Imported(imported) = cold.decode()? else { return Err(invalid_restore()) };
        let frame = birth.frame(BIRTH).ok_or_else(invalid_restore)?;
        let place = StoredFrame::decode(&frame.body)?.opening.header.coordinates()?.place();
        Ok(LossRoot::Imported {
            signed: cut.agrees(
                cold.digest(), database.into_bytes(),
                imported.predecessor().into_bytes(), imported.birth_version().0, imported.root_publish.t_through.0,
            ),
            placed: fork.open_import(BIRTH.0, place).is_some(),
            owned: super::pipeline_step::loss_image_owned(
                imported.lost.is_some(), imported.owner == database,
                matches!(cold.basis, rtdb_fold_persisted::durable_roots::RootBasis::Empty),
            ),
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

    /// The packet of this database's birth record, and the birth that it states.
    async fn fork_birth(&self) -> Result<(CommittedPacket, ForkedBirth)> {
        let packet = self.database.archive_source().birth(self.database.log().as_ref()).await?.ok_or_else(birth_evidence_missing)?;
        let fork = forked(&packet)?.ok_or_else(invalid_restore)?;
        Ok((packet, fork))
    }

    /// Resolves an administrative TIME on the same surviving version line used by reads and forks.
    pub async fn resolve_restore_time(&self, time: Timestamp) -> Result<TerminalCut> {
        let (floor, _) = self.restore_floor().await?;
        let opened = self.open_restore_basis(floor, BasisRequest::AsOf(time)).await?;
        Ok(TerminalCut { position: opened.cut().position(), time_micros: opened.recorded_time().map(|time| time.0) })
    }

    async fn open_restore_basis(&self, floor: RestorableFloor, request: BasisRequest) -> Result<rtdb_history::basis::OpenedBasis<()>> {
        let head = self.database.require_prefix()?.transactions.head();
        let floor_time = floor.time_micros.map(Timestamp);
        let inherited = step::inherited_floor(self.birth_version().await?.map(|version| version.0), floor.position)
            .map(|version| (Version(version), floor_time));
        open_basis(head, &self.database.buffers, BasisHead::Applied(self.restore_head()?), request, Version(floor.position),
            Timestamp(port_step::time_or_least(floor.time_micros)), inherited, ()).await
    }

    async fn require_unretired_basis(&self, position: u64) -> Result<()> {
        let options = &self.database.options;
        rtdb_erase_ledger::retirement::require_lineage_basis(
            self.database.store.as_ref(), &options.domain, options.database, position,
        ).await
    }

    fn unwoken_version(&self) -> Result<Option<Version>> {
        let state = self.database.require_prefix()?;
        let meta = &state.transactions.head().meta;
        Ok(if step::unwoken_fork(meta.is_forked(), state.head.0) { meta.inherited_birth_version() } else { None })
    }

    /// The version of the head that a restore meets.
    fn restore_head(&self) -> Result<Version> {
        let state = self.database.require_prefix()?;
        self.unwoken_version()?.map_or_else(|| state.stream.version(state.head), Ok)
    }

    pub(super) fn at_restore_head(&self, version: Version) -> Result<bool> {
        Ok(order_step::at_head(version.0, self.restore_head()?.0))
    }

    /// What a restore to `cut` appends over this head. `rooted` says that a published root holds it.
    fn ordered_restore(&self, cut: Version, rooted: bool) -> Result<RestoreOrder> {
        Ok(order_step::ordered(cut.0, self.restore_head()?.0, rooted))
    }

    /// The recorded time of the ordered cut `to`, and the evidence that a restore to it names. `None` for the evidence of the
    /// head itself, which a restore leaves where it is.
    pub(super) async fn exact_restore_cut(&self, to: TerminalCut) -> Result<(Option<Timestamp>, Option<RestoreCutProof>)> {
        let target = Version(to.position);
        let head = self.database.require_prefix()?.transactions.head().cut().basis.version();
        if step::beyond_heads(target.0, head.0, self.restore_head()?.0) { return Err(unsealable_restore_cut()); }
        let (floor, inherited) = self.restore_floor().await?;
        let opened = self.open_restore_basis(floor, BasisRequest::Exact(target)).await?;
        self.require_unretired_basis(target.0).await?;
        let at_birth = step::through_birth(target.0, self.birth_version().await?.map(|version| version.0));
        let time = opened.recorded_time();
        if !plan_step::cut_time_agrees(to.time_micros, time.map(|time| time.0)) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_CUT, "The restore cut's time disagrees with its recorded time"));
        }
        let facts = CutFacts {
            position: target.0, floor: floor.position, floor_proof: inherited.is_some(), at_birth, at_head: self.at_restore_head(target)?,
        };
        Ok((time, self.cut_proof(target, facts, inherited).await?))
    }

    /// The proof that [`judge_step::evidence`] asks for of the cut at `target`. `inherited` came with the restorable floor.
    async fn cut_proof(
        &self, target: Version, facts: CutFacts, inherited: Option<RestoreCutProof>,
    ) -> Result<Option<RestoreCutProof>> {
        Ok(match judge_step::evidence(facts) {
            CutEvidence::Floor => inherited,
            CutEvidence::Genesis => Some(RestoreCutProof::Genesis),
            CutEvidence::Head => None,
            CutEvidence::Frame => Some(self.frame_proof(target).await?),
            unproven @ (CutEvidence::Foreign | CutEvidence::BirthMissing) => return Err(unproven_cut(unproven)),
        })
    }

    /// The proof that the original record at `target` gives.
    async fn frame_proof(&self, target: Version) -> Result<RestoreCutProof> {
        let view = self.database.write_view();
        let packet = view.adapter_cut_evidence(target.0).await?.ok_or_else(missing_restore_evidence)?;
        let frame = packet.frame(view.cut_lsn(target)?).ok_or_else(invalid_restore)?;
        let opening = StoredFrame::decode(&frame.body)?.opening;
        Ok(RestoreCutProof::Exact(ExactRestoreCut {
            frame: opening.encode()?.to_vec(), seal: packet_seal(opening.header.digest(), &packet)?,
        }))
    }

    /// What the birth root of a loss successor proves. `continues` says that it took over the history of the lost database.
    async fn loss_root(&self, packet: &CommittedPacket, fork: ForkedBirth, continues: bool) -> Result<LossRoot> {
        if !continues { return Ok(LossRoot::Unread); }
        match fork.import_cut() {
            Some(cut) => self.imported_loss_root(packet, fork, cut).await,
            None => Ok(LossRoot::Inherited(
                self.database.require_prefix()?.transactions.head().meta.inherited_birth_version().map(|version| version.0),
            )),
        }
    }

    /// The restore that `retry` recorded. One that was given up answers [`crate::errors::RESTORE_GIVEN_UP`]. One whose record is
    /// committed while its evidence is still to come answers an unknown outcome, never "restored" and never "not restored".
    pub async fn recorded_restore(&self, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        let options = &self.database.options;
        let stored = receipt_seals::restore(self.database.store.as_ref(), &options.domain, options.database, &retry).await?;
        if let Some(bytes) = stored {
            return RecordedRestore::decode(&bytes, options.database, retry, self.database.log().as_ref())
                .map(Some).map_err(Anomaly::with_prior_use_unknown);
        }
        self.require_never_recorded(retry).await?;
        Ok(None)
    }

    /// Refuses the key of a restore that has no receipt, although the history or the cell's record knows it or it was given up.
    async fn require_never_recorded(&self, retry: [u8; 32]) -> Result<()> {
        if self.ordered_under(retry)? { return Err(missing_restore_evidence().with_prior_use_unknown()); }
        let restore = self.database.standing().await?.restore;
        if restore.committed.is_some_and(|committed| committed.retry == retry) {
            return Err(missing_restore_evidence().with_prior_use_unknown());
        }
        if restore.given_up == Some(retry) { return Err(given_up_restore()); }
        Ok(())
    }

    /// Whether the history holds a restore that was ordered under `retry`.
    fn ordered_under(&self, retry: [u8; 32]) -> Result<bool> {
        let ordered = |restore: &Restore| restore.scope_change.as_ref().is_some_and(|scope| scope.retry_digest == retry);
        Ok(self.database.require_prefix()?.transactions.head().meta.restores().iter().any(ordered))
    }

    /// The cut that reads as of `time`, and its recorded time.
    async fn cut_as_of(&self, time: Timestamp) -> Result<(Version, Option<Timestamp>)> {
        let (floor, _) = self.restore_floor().await?;
        let selected = self.open_restore_basis(floor, BasisRequest::AsOf(time)).await?;
        self.require_unretired_basis(selected.cut().position()).await?;
        Ok((selected.cut().version(), selected.recorded_time()))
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

/// The refusal of a cut that nothing proves.
fn unproven_cut(unproven: CutEvidence) -> Anomaly {
    if matches!(unproven, CutEvidence::Foreign) { unsealable_restore_cut() } else { missing_restore_evidence() }
}

/// Refuses a fork whose installed root is neither the one that it was born on nor the one that a declared loss continues.
fn require_birth_root(
    birth: &rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth, installed: Option<rtdb_log::DurableRoot>,
) -> Result<()> {
    let same_root = installed.is_some_and(|root| root.matches(&birth.image().root));
    let declared_loss = matches!(birth.fork().cut, rtdb_fold_contract::durable_roots::ForkCut::DeclaredLoss { .. });
    if floor_step::stands_on_birth(same_root, declared_loss) { Ok(()) } else { Err(invalid_restore()) }
}

fn unsealable_restore_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The restore cut identifies no committed frame")
}

fn missing_restore_evidence() -> Anomaly {
    Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The packet that proves the restore is not archived yet")
}

/// The head of the writer, flushed into a registered root. The restore's record is appended over it.
struct FlushedPoint {
    head: rtdb_fold_persisted::head::HeadState,
    registered: RegisteredRetainedRoot,
    /// The system time of the version that the restore goes back to.
    cap: Timestamp,
}

fn no_rewind(refusal: rewind_run::Refusal<Anomaly>) -> Anomaly {
    match refusal {
        rewind_run::Refusal::Failed(error) => error,
        rewind_run::Refusal::Unfit | rewind_run::Refusal::Used | rewind_run::Refusal::Stray => invalid_restore(),
    }
}

/// The restore of the writer's own head, up to its record.
struct RewindPort<'r, 'd> {
    forks: &'r mut Forks<'d>,
    order: &'r Order,
    /// Holds the chosen cut across the flush, so that compaction, a floor raise and a trim honour it (C15-10).
    pin: Option<super::read_pins::ReadPin>,
    /// The recorded time of the chosen cut.
    recorded: Option<Timestamp>,
    /// The evidence that the record of an ordered cut names for it.
    proof: Option<RestoreCutProof>,
    point: Option<FlushedPoint>,
}

impl RewindPort<'_, '_> {
    async fn run(self) -> Result<(rewind_run::Point, Self)> {
        let Ok((found, port)) = drive(lent(rewind_run::begin(false), self), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(rewind_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        Ok((found.map_err(no_rewind)?, port))
    }

    /// Orders the asked cut against the head as it is.
    async fn judge(&mut self) -> Result<rewind_run::Told<Anomaly>> {
        let database = &*self.forks.database;
        database.authority()?;
        database.require_live_seat()?;
        let history = database.fork_history();
        let version = match self.order {
            Order::AsOf(time) => {
                let (version, recorded) = history.cut_as_of(*time).await?;
                self.recorded = recorded;
                version
            }
            Order::Cut { to, .. } => {
                (self.recorded, self.proof) = history.exact_restore_cut(*to).await?;
                Version(to.position)
            }
        };
        self.pin = Some(database.read_pins.pin(version, self.recorded.unwrap_or(Timestamp::MIN)));
        // The flush gives the head a published root before the record names one.
        Ok(rewind_run::Told::Ordered(history.ordered_restore(version, true)?))
    }

    /// The time that the restored database reads as of.
    async fn cap(&self) -> Result<Timestamp> {
        let looks_up = match self.order {
            Order::AsOf(_) => return Ok(Timestamp(port_step::time_or_least(self.recorded.map(|time| time.0)))),
            Order::Cut { .. } => admit_step::looks_up_time(matches!(self.proof, Some(RestoreCutProof::ForkBirth(_))), self.recorded.is_some()),
        };
        let Order::Cut { to, .. } = self.order else { return Err(invalid_restore()) };
        let time = if looks_up { self.forks.database.fork_history().restore_cap_time(Version(to.position)).await? } else { self.recorded };
        Ok(Timestamp(evidence_step::cap_time(time.map(|time| time.0))))
    }

    async fn flush(&mut self) -> Result<()> {
        let cap = self.cap().await?;
        let state = self.forks.database.require_prefix()?;
        let frontier = state.transactions.head().cut().basis.version();
        let (registered, _) = self.forks.local_retained_root_covering(frontier).await?;
        let head = self.forks.database.require_prefix()?.transactions.head().clone();
        if !head.live().last_writes().is_empty() {
            return Err(Anomaly::from_code(crate::errors::RESTORE_UNFLUSHED,
                "Rows remain above the restore's flush; restore again"));
        }
        self.point = Some(FlushedPoint { head, registered, cap });
        Ok(())
    }

    async fn keep(&mut self, position: u64) -> Result<()> {
        let history = self.forks.database.fork_history();
        let (floor, _) = history.restore_floor().await?;
        require_kept_basis(floor.position, position)?;
        history.open_restore_basis(floor, BasisRequest::Exact(Version(position))).await?;
        Ok(())
    }

    fn place(&self) -> Result<rewind_run::Told<Anomaly>> {
        let database = &self.forks.database;
        let at = database.seat.phase.writer().ok_or_else(rtdb_log::errors::no_writer)?.next;
        Ok(rewind_run::Told::Stands { last: database.require_prefix()?.head.0, at: at.0 })
    }

    async fn answer(&mut self, ask: rewind_run::Ask) -> Result<rewind_run::Told<Anomaly>> {
        use rewind_run::{Ask, Told};

        match &ask {
            Ask::Judge => self.judge().await,
            Ask::Place => self.place(),
            Ask::Flush => self.flush().await.map(|()| Told::Done),
            Ask::Erases => self.forks.database.erasure_work().refresh_ledgers_now().await.map(|()| Told::Done),
            asked @ (Ask::Keep { position } | Ask::Name { position }) => self.judge_again(asked, *position).await.map(|()| Told::Done),
        }
    }

    /// Judges the chosen cut once more: by the retired erases for [`rewind_run::Ask::Name`], else by the floor and the history.
    async fn judge_again(&mut self, asked: &rewind_run::Ask, position: u64) -> Result<()> {
        if !matches!(asked, rewind_run::Ask::Name { .. }) { return self.keep(position).await; }
        self.forks.database.fork_history().require_unretired_basis(position).await?;
        Ok(())
    }
}
