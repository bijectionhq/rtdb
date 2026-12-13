//! A restore in place of a database of more than one shard (SHARD-v2 R60 §1, §4): the whole database rolls back, in place, to one
//! version `C` of home's version line, keeping its name, its id and its shards.
//!
//! The procedure:
//!
//! 1. **Pause (A1).** Home enters *Restoring* ([`Home::enter_restoring`]): no grant, home's own included, and no owner's client batch
//!    above the held cut. Every owner then settles what it was granted before the pause ([`Home::await_owners_settled`], M1): its
//!    keyed acknowledgement that it holds no further acknowledgement to give. The lanes stay running until this settles.
//! 2. **Flush (A2).** Every owner holding rows above its root flushes them: a writer here through its own flush, an owner seated on
//!    another node through home's `FlushThrough` mail, answered by its `PublishShardRoot` ([`Home::flush_through`],
//!    [`Home::await_shard_root`]). Home then publishes the root of roots listing every owner's root, so the root the record names
//!    exists before the record does, and no owner holds a live row the record would have to undo.
//! 3. **The cut (RC1, RC5, RC6).** `C` is the last version of the line at or below the time asked: the line's times never fall, so it
//!    is the lowest, over the owners whose head is later than the time, of their own last version at that time
//!    ([`line_batch_at`]). An owner whose every batch is at or before it bounds nothing. Under strict times RC6 is the identity, and a
//!    time inside an earlier restore's undone interval goes to that restore's cut, as at N = 1.
//! 4. **The record.** Home begins `Restored{cap, position: C}` with every owner's persisted census at the cut, after any open slot of
//!    home (A20), commits it once every `Xact` below it is decided, and every writer here applies it before any later version: an
//!    owner on another node applies it on home's push ([`ShardWriter::apply_restored`]). Home waits for every owner's acknowledgement.
//! 5. **The new incarnation.** Each owner reconciles ordinary ROW deadline slots and the fired order at `C` before applying the record.
//!    Each owner folds its escrow headroom back (R59), home folds the blocks of owners the placement no
//!    longer names, every owner's held answers before the record are retired (R42), and home publishes the root of roots that names
//!    the caps.
//!
//! 6. **The marker.** The writer publishes the restore marker of home's `Restored` frame, the authenticated sealed restore opening
//!    a named head read takes its incarnation generation's low word from, as N = 1's restore does (round 54).
//!
//! The cut and its time, the undone interval with the owners that had a write in it, and every cause the procedure joined are on
//! the receipt (S7): the sibling `RestoreCause` section of the `Restored` entry carries the causes and the owners.
//!
//! At N = 1 none of this runs: the writer's own [`rtdb_writer::Forks::restore_to`] restores, byte for byte as before.

use crate::HeadPlacement as _;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{head::HeadState, sections::{CensusSnapshot, PersistedCensus}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::lineage::{Cause, RestoreCause};
use rtdb_unit_store::{reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, schema::Framed, timestamp::Timestamp};

use super::{Sharded, invalid};
use crate::multi::registered_roots::{RegisteredHomeRoot, require_home, retired as retired_root};
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use crate::ShardDatabases as _;
use crate::multi::failover::driver::DETECTION_INTERVAL;
use rtdb_fold_persisted::catalog::ShardRoot;

/// What a restore of a database of shards reads off the database's writer before it takes the runtime.
pub(crate) struct RestoreContext {
    pub database: uuid::Uuid,
    pub buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub publication: rtdb_writer::flush::Publication,
    pub names: rtdb_keys::lineage::ObjectNameKey,
    pub store: Arc<UnitStore>,
    /// The writer's commit time: the census moments of the restored head start at or above it.
    pub commit_time: Timestamp,
    /// The predecessor the `Restored` names (SHARD-v2 R60 §4, L6, engine audit A9): the version of the newest restore home's head
    /// folded, authenticated before the record names it, through the retained restore index to its signed opening at its own home
    /// LSN, or as the first mark of a successor's birth, which no `Restored` frame holds ([`DbHead::birth_succession`]). A version
    /// of home's line, never the log position its frame lies at. `None` where home folded no restore.
    ///
    /// [`DbHead::birth_succession`]: rtdb_fold_persisted::history::DbHead::birth_succession
    pub predecessor: Option<Version>,
    pub custody_edep: Option<u64>,
}

/// What a restore in place of a database of shards did (SHARD-v2 R60 §4, L6, S7): what [`rtdb_writer::Forks::restore_to`] answers at
/// N = 1, the position of home's `Restored` frame, whose restore marker the writer publishes as N = 1's restore does (round 54), and
/// the receipt's cut, undone interval and causes. A restore that undid nothing carries no marker and none of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoredShards {
    pub restored: rtdb_writer::Restored,
    pub marker: Option<logkeeper_contract::Lsn>,
    pub stamped_head: Option<logkeeper_contract::Lsn>,
    /// The cut `C` and the time it reads at.
    pub cut: Option<(Version, Timestamp)>,
    /// The undone interval `(C, vr]`, `vr` the `Restored` record's own version, and the owners with a write in it.
    pub undone: Option<(Version, Version, Vec<u32>)>,
    /// Every cause of the procedure, in the order it joined.
    pub causes: Vec<Cause>,
    /// The opening of the cut `C`, by the topology at `C` (SHARD decision 11.1).
    pub certificate: Option<rtdb_history::certificate::CutOpening>,
}

/// What a restore in place goes to (SHARD-v2 R60 §4): a time of the line, keeping the undone head under a name or not, or an exact
/// version of home's line, the lifecycle Rewind.
enum RestoreTo {
    Time { time: Timestamp, keep_undone: Option<String> },
    Version { version: Version, retry_digest: [u8; 32] },
}

impl RestoredShards {
    /// A restore that undid nothing: nothing is later than the cut asked.
    fn unchanged(restored: rtdb_writer::Restored) -> Self { Self { restored, marker: None, stamped_head: None, cut: None, undone: None, causes: Vec::new(), certificate: None } }
}

/// The cut of a restore to `time` on the version line (R60 §1 "Restore to T", RC6): the lowest, over `heads` whose own head is later
/// than `time`, of their last version at or below it; `None` where no head is later, so nothing is undone. Each head's batches are
/// its own stream's, whose times never fall along the line, so its last version at `time` is one below its first batch after it.
pub(crate) async fn line_batch_at(
    heads: &[(ShardId, HeadState)], buffers: &Arc<rtdb_unit_store::cache::BufferPool>, time: Timestamp,
) -> Result<Option<Version>> {
    let mut cut: Option<Version> = None;
    for (_, head) in heads {
        if head.cut().system_time <= time {
            continue;
        }
        let at = rtdb_fold_persisted::persisted::batch_at(head, buffers, time).await?;
        cut = Some(cut.map_or(at, |cut| cut.min(at)));
    }
    Ok(cut)
}

/// The time of the line at `cut`: the greatest time any of `heads` records at or below it (`Timestamp::MIN` where none records one).
pub(crate) async fn line_time(
    heads: &[(ShardId, HeadState)], buffers: &Arc<rtdb_unit_store::cache::BufferPool>, cut: Version,
) -> Result<Timestamp> {
    let mut time = Timestamp::MIN;
    for (_, head) in heads {
        if let Some(at) = rtdb_fold_persisted::persisted::recorded_time(head, buffers, cut).await? {
            time = time.max(at);
        }
    }
    Ok(time)
}

/// The cut of a fork at `from` on the version line of `database` (SHARD-v2 R60 §1 "Fork at c", P1 §4), over `heads`, home's first,
/// every owner's head at rest: the line's head for `Head`, the greatest version and time any head holds; a version's time from the
/// heads' durable batch times; a time's batch from them, the line's head where no head is later. A version inside an earlier
/// restore's undone interval of home's is refused as at N = 1, and a version with no time on the line `FORK_POSITION`.
pub(crate) async fn line_cut(
    database: uuid::Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom, heads: &[(ShardId, HeadState)],
    buffers: &Arc<rtdb_unit_store::cache::BufferPool>,
) -> Result<rtdb_value::coord::TimedCut> {
    use rtdb_fold_persisted::persisted::history::ForkFrom;
    let head_version = heads.iter().map(|(_, head)| head.cut().basis.version()).max().unwrap_or(Version(0));
    let head_time = heads.iter().map(|(_, head)| head.cut().system_time).max().unwrap_or(Timestamp::MIN);
    let (position, time) = match from {
        ForkFrom::Head => (head_version, head_time),
        ForkFrom::Exact { position, time } => (Version(position), time),
        ForkFrom::Position(position) => (Version(position), line_time(heads, buffers, Version(position)).await?),
        ForkFrom::AsOf(time) => {
            let position = line_batch_at(heads, buffers, time).await?.unwrap_or(head_version);
            (position, line_time(heads, buffers, position).await?)
        }
    };
    if let Some((_, home)) = heads.first() {
        home.meta.check_birth_version(position)?;
        if matches!(from, ForkFrom::Position(_) | ForkFrom::Exact { .. }) {
            home.meta.check_not_undone(position.0)?;
        }
    }
    if time == Timestamp::MIN {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FORK_POSITION, "The fork's version has no time on the database's line"));
    }
    Ok(rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new(*database.as_bytes(), position.0), system_time: time })
}

/// `cut` snapped below the ties of the line (R60 RC6, `C := batch_at(t(C+1) − 1µs)`), over the durable batch times of `heads`: where
/// a head holds a batch above `cut` at or before the line's time at `cut`, the cut goes to the last version of the line strictly
/// before that time, so the time cap never keeps a frame above it (V11). Under strict times it is `cut`.
pub(crate) async fn snap_ties(
    heads: &[(ShardId, HeadState)], buffers: &Arc<rtdb_unit_store::cache::BufferPool>, cut: Version,
) -> Result<Version> {
    let time = line_time(heads, buffers, cut).await?;
    if time == Timestamp::MIN {
        return Ok(cut);
    }
    let mut tied = false;
    for (_, head) in heads {
        if head.cut().basis.version() > cut && rtdb_fold_persisted::persisted::batch_at(head, buffers, time).await? > cut {
            tied = true;
        }
    }
    if !tied {
        return Ok(cut);
    }
    Ok(line_batch_at(heads, buffers, Timestamp(time.0 - 1)).await?.map_or(cut, |below| below.min(cut)))
}

/// Refuses [`RESTORE_PREDECESSOR`](crate::errors::RESTORE_PREDECESSOR) a `Restored` whose predecessor, `folded`, the version of the
/// newest restore home's head folded, is not `authenticated`, the one the restore authenticated on the version line before its pause
/// (SHARD-v2 R60 §4, L6, engine audit A9): the record names the immediately preceding committed `Restored`, or the successor's birth
/// mark, as a version, and only one a reader of the chain can follow.
pub(crate) fn require_predecessor(folded: Option<Version>, authenticated: Option<Version>) -> Result<()> {
    if folded != authenticated {
        return Err(Anomaly::from_code(crate::errors::RESTORE_PREDECESSOR,
            "Home's head folded another restore than the predecessor its restore authenticated; restore again"));
    }
    Ok(())
}

/// `position` moved below every earlier restore whose undone interval holds it, as a cut at N = 1 is ([`DbHead::restores`]).
///
/// [`DbHead::restores`]: rtdb_fold_persisted::history::DbHead::restores
pub(crate) fn surviving(meta: &rtdb_fold_persisted::history::DbHead, position: Version) -> Version {
    Version(meta.restores().iter().rev().fold(position.0, |position, restore| {
        if restore.position < position && position <= restore.at { restore.position } else { position }
    }))
}

impl Sharded {
    /// Waits until home holds, for each `(owner, head)` of `flushing`, a root its seat published at a frontier at or above `head`
    /// (R60 S3, A2): the answer to the `FlushThrough` home posted it. Refused Busy `rtdb.shard/root-uncovered` naming the first owner
    /// still short after the detection interval; the mail stays posted and a repeat of the restore finishes it.
    pub(super) async fn await_published(&self, flushing: &[(ShardId, Version)]) -> Result<()> {
        let deadline = tokio::time::Instant::now() + DETECTION_INTERVAL;
        loop {
            let published = self.home.published_roots();
            let short = flushing.iter().find(|(shard, head)| {
                !published.iter().any(|root| root.shard == *shard && root.frontier >= *head)
            });
            let Some((shard, _)) = short else { return Ok(()) };
            if tokio::time::Instant::now() >= deadline {
                return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "An owner did not publish a root covering its stream within the detection interval")
                    .with_context("shard", shard.0.into()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Restores this database of shards in place to `time` (R60 §1, §4), answering what [`rtdb_writer::Forks::restore_to`] answers at
    /// N = 1. `keep_undone` keeps the undone head in a fork of the database of shards at the pre-restore root of roots, which A2's
    /// flush publishes before the `Restored` record names it ([`Sharded::keep_undone`]).
    /// A restore asked while a declared loss of an owner is in progress joins its procedure (L7): one cut, every cause named.
    pub(crate) async fn restore_to_time(
        &mut self, context: RestoreContext, time: Timestamp, keep_undone: Option<String>,
    ) -> Result<RestoredShards> {
        self.invalidate_first_split_scan().await;
        if self.home.loss_roster_is_open() || !self.home.declared_losses().is_empty() {
            return self.lose_owners(context, Vec::new(), Some(time)).await?.into_restore();
        }
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let floor = home_head.catalog().fold().read_floor();
        if time < floor {
            return Err(rtdb_fold_persisted::persisted::history::before_history(floor));
        }
        self.restore_in_pause(&context, RestoreTo::Time { time, keep_undone }).await
    }

    /// Rewinds this database of shards in place to `version`, an exact version of home's line (SHARD-v2 R60 §4, A1–A2; the Rewind
    /// of the lifecycle desk): the procedure of [`Sharded::restore_to_time`] at the cut asked rather than one a time selects, so the
    /// receipt names that version, the undone interval up to the `Restored` record's own version and its home LSN, the marker the
    /// writer publishes. A version at or above the line's head undoes nothing and records nothing; a version inside an earlier
    /// restore's undone interval is refused as at N = 1, and one below the raised floor `rtdb/cut-retired`. A version with no time on
    /// the line, or one whose time another owner's later batch shares, so a time cap would keep that batch (RC6, V11), is refused
    /// `rtdb.multi/restore-cut`. A repeat of a rewind that landed, with nothing written above its record since, answers the restore it
    /// made. A declared loss of an owner in progress refuses the rewind `rtdb.shard/restoring`: its procedure fixes its own cut.
    pub(crate) async fn restore_to_version(&mut self, context: RestoreContext, version: Version, retry_digest: [u8; 32]) -> Result<RestoredShards> {
        self.invalidate_first_split_scan().await;
        if self.home.loss_roster_is_open() || !self.home.declared_losses().is_empty() {
            return Err(Anomaly::from_code(crate::errors::RESTORING, "A declared loss of an owner fixes its own cut; rewind once it finished"));
        }
        self.restore_in_pause(&context, RestoreTo::Version { version, retry_digest }).await
    }

    /// Steps 1 and 2 of every restore in place (A1, A2): the pause, held whatever the restore answers, every owner settled, and every
    /// owner's rows in files under the root of roots listing each owner's root; then the restore `to` at its cut.
    async fn restore_in_pause(&mut self, context: &RestoreContext, to: RestoreTo) -> Result<RestoredShards> {
        let placement = self.home.placement();
        let owners: BTreeSet<ShardId> = std::iter::once(ShardId::HOME)
            .chain(placement.independent_streams().map(|(shard, _)| shard)).collect();
        // 1. The pause: nothing is granted from here, so every owner's granted versions only settle.
        self.home.enter_restoring(Version(u64::MAX));
        self.resume();
        let restored = self.restore_paused(context, to, &owners).await;
        self.home.leave_restoring();
        restored
    }

    async fn restore_paused(&mut self, context: &RestoreContext, to: RestoreTo, owners: &BTreeSet<ShardId>) -> Result<RestoredShards> {
        self.home.await_owners_settled(owners, DETECTION_INTERVAL).await?;
        self.rest().await?;
        if let RestoreTo::Version { version, retry_digest } = &to {
            let line_head = owners.iter().filter_map(|owner| {
                self.writers.get(owner).map(|writer| writer.head().cut().basis.version())
                    .or_else(|| self.home.stream_head(*owner))
            }).max().unwrap_or(Version(0));
            let home = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
            if let Some(root) = RegisteredRetainedRoot::newest_published(&context.store, context.database).await? {
                let (at, digest) = root.identity();
                let summary = rtdb_writer::Restored {
                    cap: home.cut().system_time, at: at.0, root: digest, kept: None,
                };
                if let Some(answer) = self.restore_at_line_head(context, *version, *retry_digest, line_head, summary).await? {
                    return Ok(answer);
                }
            }
        }
        // 2. Every owner's rows into files, and the root of roots listing each owner's root.
        let (home_root, heads) = self.flush_owners(owners).await?;
        match to {
            RestoreTo::Time { time, keep_undone } => self.restore_flushed(context, time, &home_root, &heads, keep_undone).await,
            RestoreTo::Version { version, retry_digest } => self.rewind_flushed(context, version, retry_digest, &home_root, &heads).await,
        }
    }

    async fn restore_flushed(
        &mut self, context: &RestoreContext, time: Timestamp, home_root: &ShardRoot, heads: &[(ShardId, HeadState)],
        keep_undone: Option<String>,
    ) -> Result<RestoredShards> {
        // 3. The cut, over every owner's head: home's, those of the writers here, and each other owner's published root.
        let Some(cut) = line_batch_at(heads, &context.buffers, time).await? else {
            // Nothing is later than the time: the restore changes nothing, keeps nothing and reports the time.
            return Ok(RestoredShards::unchanged(rtdb_writer::Restored { cap: time, at: home_root.through.0, root: home_root.root.digest, kept: None }));
        };
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let cut = surviving(&home_head.meta, cut);
        home_head.meta.check_birth_version(cut)?;
        home_head.meta.check_retained_version(cut)?;
        // Every acknowledgement held at admission is answered from here (L1).
        self.home.fix_cut(cut);
        // The kept fork is a fork of the database of shards at the pre-restore head: A2's root of roots, which exists before the
        // record does (R60 §4), pinned for it before the record names it.
        let kept = match keep_undone {
            Some(name) => Some(self.keep_undone(context, &home_head.meta, name, home_root).await?),
            None => None,
        };
        self.commit_restore(context, cut, time, home_root, heads, vec![Cause::Restore { to_micros: time.0 }], &[], kept).await
    }

    async fn rewind_flushed(
        &mut self, context: &RestoreContext, version: Version, retry_digest: [u8; 32], home_root: &ShardRoot, heads: &[(ShardId, HeadState)],
    ) -> Result<RestoredShards> {
        let line_head = heads.iter().map(|(_, head)| head.cut().basis.version()).max().unwrap_or(Version(0));
        let time = line_time(heads, &context.buffers, line_head).await?;
        let summary = rtdb_writer::Restored { cap: time, at: home_root.through.0, root: home_root.root.digest, kept: None };
        if let Some(answer) = self.restore_at_line_head(context, version, retry_digest, line_head, summary).await? {
            return Ok(answer);
        }
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        if let Some(answered) = self.rewound_already(&home_head.meta, version, line_head, context.custody_edep).await? {
            return Ok(answered);
        }
        // 3. The cut is the version asked, exact on the line (RC1, RC5, RC6).
        home_head.meta.check_not_undone(version.0)?;
        home_head.meta.check_birth_version(version)?;
        home_head.meta.check_retained_version(version)?;
        let time = line_time(heads, &context.buffers, version).await?;
        if time == Timestamp::MIN {
            return Err(Anomaly::from_code(rtdb_writer::errors::RESTORE_CUT, "The rewind's version has no time on the database's line")
                .with_context("version", version.0.into()));
        }
        if snap_ties(heads, &context.buffers, version).await? != version {
            return Err(Anomaly::from_code(rtdb_writer::errors::RESTORE_CUT,
                "Another owner's batch above the rewind's version shares its time, which a time cap would keep")
                .with_context("version", version.0.into()));
        }
        // Every acknowledgement held at admission is answered from here (L1).
        self.home.fix_cut(version);
        self.commit_restore(context, version, time, home_root, heads, vec![Cause::Restore { to_micros: time.0 }], &[], None).await
    }

    async fn restore_at_line_head(
        &mut self, context: &RestoreContext, cut: Version, retry_digest: [u8; 32], through: Version,
        summary: rtdb_writer::Restored,
    ) -> Result<Option<RestoredShards>> {
        use rtdb_fold_persisted::history::custody_edep::EdepHeadRestore;

        let mut answer = RestoredShards::unchanged(summary);
        if let Some(cover) = context.custody_edep
            && let Some(lsn) = self.stamped_head_retry(cut, retry_digest, through, cover).await?
        {
            for writer in self.writers.values_mut() {
                writer.catch_up().await?;
            }
            answer.stamped_head = Some(lsn);
            return Ok(Some(answer));
        }
        if cut < through {
            return Ok(None);
        }
        if let Some(cover) = context.custody_edep {
            if cut != through {
                return Err(Anomaly::from_code(rtdb_writer::errors::RESTORE_CUT, "The restore target lies above the head"));
            }
            let marker = EdepHeadRestore { cut, retry_digest };
            let bound = self.home.begin_global_after_slot(marker.entry(cover)?).await?.commit().await?;
            for writer in self.writers.values_mut() {
                writer.catch_up().await?;
            }
            answer.stamped_head = Some(bound.lsn);
        }
        Ok(Some(answer))
    }

    async fn stamped_head_retry(
        &self, cut: Version, retry_digest: [u8; 32], through: Version,
        cover: u64,
    ) -> Result<Option<logkeeper_contract::Lsn>> {
        use rtdb_fold_persisted::history::custody_edep::EdepHeadRestore;

        if cut >= through {
            return Ok(None);
        }
        for frame in crate::own_tail(self.home_log().as_ref(), ShardId::HOME, cut, through).await? {
            let Some((marker, recorded)) = EdepHeadRestore::read(&frame.sections)? else { continue };
            if marker == (EdepHeadRestore { cut, retry_digest }) && recorded == cover {
                return Ok(Some(frame.lsn));
            }
        }
        Ok(None)
    }

    /// The receipt of the rewind to `version` home's head folded last, where nothing was written above its record since (`line_head`
    /// is its marker): a repeat of a rewind that landed answers the restore it made, read back off home's own frame at the marker,
    /// its `RestoreCause` naming the causes and the owners with a write in the undone interval. `None` for any other head.
    async fn rewound_already(
        &self, meta: &rtdb_fold_persisted::history::DbHead, version: Version, line_head: Version,
        cover: Option<u64>,
    ) -> Result<Option<RestoredShards>> {
        let Some(last) = meta.restores().last() else { return Ok(None) };
        let marker = Version(last.at);
        if last.position != version.0 || marker != line_head {
            return Ok(None);
        }
        let log = Arc::clone(self.home_log());
        for frame in crate::own_tail(log.as_ref(), ShardId::HOME, Version(marker.0.saturating_sub(1)), marker).await? {
            if frame.version != marker {
                continue;
            }
            let Some(cause) = frame.sections.decode_section::<RestoreCause>()? else { continue };
            let recorded = frame.sections.decode_section::<rtdb_fold_persisted::history::custody_edep::CustodyEdep>()?;
            if recorded.map(|section| section.0) != cover {
                return Ok(None);
            }
            self.home.await_restore_applied(marker, DETECTION_INTERVAL).await?;
            return Ok(Some(RestoredShards {
                restored: rtdb_writer::Restored { cap: last.cap, at: last.through, root: last.root, kept: None },
                marker: Some(frame.lsn),
                stamped_head: None,
                cut: Some((version, last.cap)),
                undone: Some((version, marker, cause.undone_owners)),
                causes: cause.causes,
                certificate: None,
            }));
        }
        Ok(None)
    }

    /// The fork that keeps the head a restore undoes under `name` (SHARD-v2 R60 §4, A2, P1 §6): a fork of the database of shards at
    /// `home_root`, A2's root of roots, its id derived as at N = 1 ([`rtdb_writer::kept_fork_at`], refused `rtdb/name-taken` where an
    /// earlier kept fork still pinned here holds the name, and `rtdb/fold-meta-full` where home's pins are full). Its pin is protected
    /// before the `Restored` record that folds it is durable ([`Sharded::protect_pin`]), so collection keeps what it reaches, every
    /// listed owner root included, until the kept child is born on it and composes them.
    async fn keep_undone(
        &self, context: &RestoreContext, meta: &rtdb_fold_persisted::history::DbHead, name: String, home_root: &ShardRoot,
    ) -> Result<rtdb_history::lineage::KeptFork> {
        let kept = rtdb_writer::kept_fork_at(meta, context.database, name, home_root.through.0)?;
        let pinned = rtdb_history::lineage::ForkPinned::new(kept.child, home_root.through, home_root.root.digest);
        meta.fold_control(&Framed::encode(&pinned)?.into_untyped(), meta.head().basis.position())?;
        let registered = require_home(&context.store, context.database, home_root).await?;
        self.protect_pin(context.store.as_ref(), context.commit_time, registered, &pinned).await?;
        Ok(kept)
    }

    /// Protects `pinned`, a root of roots home published, for its child before any record naming the pin is durable (SHARD-v2 R60
    /// S1, P1 §6): the child's edge on that root of roots in this database's lineage, so home's current roots hold it, and home's
    /// reference to every owner database of the placement, current and retired, so each owner's collection, which runs outside
    /// home's lineage, keeps every object of its own that the pinned root of roots reaches through the owner roots it lists.
    async fn protect_pin(
        &self, store: &UnitStore, now: Timestamp, registered: RegisteredRetainedRoot, pinned: &rtdb_history::lineage::ForkPinned,
    ) -> Result<()> {
        let (at, root) = registered.identity();
        if registered.database() != self.database || (at, root) != (pinned.pin.at, pinned.pin.root) {
            return Err(retired_root());
        }
        let current = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let root_of_roots = RegisteredHomeRoot::open(current.catalog(), registered).await?;
        let root_head = crate::PlacedHead::open_catalog(root_of_roots.catalog())?.ok_or_else(retired_root)?;
        let child = pinned.child.uuid();
        rtdb_unit_store::crypt::lineage::open_edge(store, self.database, child, now.0, Some((at.0, root))).await?;
        rtdb_unit_store::crypt::lineage::root_edge(store, self.database, child, at.0, root).await?;
        for owner in crate::birth_owner_databases(root_head.shard_placement()) {
            self.own.reference(None, owner).await?;
        }
        Ok(())
    }

    /// Pins `pinned`, a root of roots home published, for its child (SHARD-v2 R60 S1, P1 §6): protected first
    /// ([`Sharded::protect_pin`]), then `ForkPinned` appended on home's stream by home's writer, the log's one appender, and folded
    /// into home's head.
    pub(crate) async fn pin_fork(&mut self, store: &UnitStore, now: Timestamp, pinned: rtdb_history::lineage::ForkPinned) -> Result<()> {
        self.rest().await?;
        let registered = RegisteredRetainedRoot::require(store, self.database, logkeeper_contract::Lsn(pinned.pin.at.0), pinned.pin.root).await?;
        self.protect_pin(store, now, registered, &pinned).await?;
        let section = Framed::encode(&pinned)?.into_untyped();
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        home_writer.append_home_sections(rtdb_history::Entry::new(vec![section])?).await?;
        Ok(())
    }

    /// Every owner of `owners` with rows above its root flushes them (R60 §4 A2): a writer here through its own flush, an owner seated
    /// elsewhere through home's `FlushThrough` mail and its `PublishShardRoot`; home then publishes the root of roots listing every
    /// owner's root. Answers home's root and every owner's head: home's, those of the writers here, and each other owner's published
    /// root's.
    pub(crate) async fn flush_owners(&mut self, owners: &BTreeSet<ShardId>) -> Result<(ShardRoot, Vec<(ShardId, HeadState)>)> {
        let remote: Vec<ShardId> = owners.iter().copied().filter(|shard| !self.writers.contains_key(shard)).collect();
        let mut flushing = Vec::new();
        for shard in &remote {
            let head = self.home.stream_head(*shard).unwrap_or(Version(0));
            let listed = self.roots().into_iter().filter(|root| root.shard == *shard).map(|root| root.frontier).max().unwrap_or(Version(0));
            if listed < head {
                self.home.flush_through(*shard, head);
                flushing.push((*shard, head));
            }
        }
        let local: Vec<ShardId> = self.writers.keys().copied().filter(|shard| *shard != ShardId::HOME).collect();
        for shard in local {
            if self.writers.get(&shard).is_some_and(|writer| writer.head().live().row_count() != 0) {
                self.flush_shard(shard).await?;
            }
        }
        // Each owner on another node answers its `FlushThrough` with its `PublishShardRoot`; the root of roots this writer then
        // publishes lists every one of them, so it covers each owner's stream head.
        self.await_published(&flushing).await?;
        let home_root = self.publish().await?;
        for (shard, head) in &flushing {
            if !self.home.root_covers(*shard, *head) {
                return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "An owner's root does not cover its stream at the restore")
                    .with_context("shard", shard.0.into()));
            }
        }
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let registered = require_home(self.flush.units(), self.database, &home_root).await?;
        let registered_home = RegisteredHomeRoot::open(home_head.catalog(), registered).await?;
        let mut heads: Vec<(ShardId, HeadState)> = self.writers.iter().map(|(shard, writer)| (*shard, writer.head().clone())).collect();
        for root in registered_home.listings().filter(|root| remote.contains(&root.root().shard)) {
            heads.push((root.root().shard, root.head(&home_head).await?));
        }
        Ok((home_root, heads))
    }

    /// Appends home's `Restored{cap, position: cut}` with every owner's census at the cut and the sibling [`RestoreCause`] naming
    /// `causes` and the owners with a write above the cut (R60 §4, L6, S7), and applies it across every writer here; then every
    /// owner's held answers before it retire (R42) and the root of roots names the caps. `lost` are the owners whose stream lay above
    /// the cut in the database a declared loss took, which no head here shows.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_restore(
        &mut self, context: &RestoreContext, cut: Version, cap: Timestamp, home_root: &ShardRoot, heads: &[(ShardId, HeadState)],
        causes: Vec<Cause>, lost: &[ShardId], kept: Option<rtdb_history::lineage::KeptFork>,
    ) -> Result<RestoredShards> {
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let registered = require_home(&context.store, context.database, home_root).await?;
        let (through, digest) = registered.identity();
        // Restoration keeps today's placement. Every destination must already hold its cells' slots and retained files.
        let placement = self.home.placement();
        let placed_at = self.home.stream_head(ShardId::HOME).unwrap_or(home_root.frontier).max(Version(placement.version()));
        crate::BirthDeadlines::at(&placement, home_head.catalog().shard_roots(), context.database, placed_at, crate::Unadopted::Refuse)?;
        // 4. The record, with every owner's census at the cut. Its predecessor is the restore home's head folded last, which the
        // context authenticated on the version line before the pause: a head that folded another since names no predecessor here.
        let previous_marker = home_head.meta.last_restore_marker();
        require_predecessor(previous_marker, context.predecessor)?;
        let restore: rtdb_fold_persisted::history::RestoreRecord = rtdb_fold_persisted::history::Restore {
            position: cut.0, cap, at: 0, through: through.0, root: digest,
            kept: kept.as_ref().map(|kept| rtdb_fold_persisted::history::KeptFork { child: kept.child.0, name: kept.name.clone() }),
            scope_change: None, previous_marker: previous_marker.map(|marker| marker.0),
        };
        let moments = heads.iter().fold(context.commit_time, |at, (_, head)| at.max(head.meta.census_fold().moment_time()));
        let mut census = Vec::with_capacity(heads.len());
        let mut keys = Vec::new();
        for (shard, head) in heads {
            let own: rtdb_fold_persisted::history::RestoreRecord =
                rtdb_fold_persisted::history::Restore { position: cut.0.min(head.cut().basis.position()), ..restore.clone() };
            let fold = head.census_at_restore(&own, moments, &context.buffers, &context.memory).await?;
            let (digest, written) = rtdb_fold_persisted::catalog::write_census_snapshot(
                context.database, &fold, &context.names, &context.publication.store,
            ).await?;
            keys.extend(written);
            census.push(PersistedCensus { shard: *shard, digest });
        }
        context.publication.keys.publish().await?;
        let section = rtdb_history::lineage::Restored {
            cap: cap.0, position: cut, at: through, root: digest, kept: kept.clone(),
            scope_change: None, previous_marker,
        };
        // S7: why the restore happened, and the owners with a write above the cut, beside the `Restored` it explains.
        let mut undone_owners: Vec<u32> = heads.iter().filter(|(_, head)| head.cut().basis.position() > cut.0).map(|(shard, _)| shard.0)
            .chain(lost.iter().map(|shard| shard.0)).collect();
        undone_owners.sort_unstable();
        undone_owners.dedup();
        let cause = RestoreCause { causes: causes.clone(), undone_owners: undone_owners.clone() };
        self.home.admit_shard_schemas().await?;
        let mut sections = vec![
            Framed::encode(&section)?.into_untyped(),
            Framed::encode(&CensusSnapshot { entries: census })?.into_untyped(),
            Framed::encode(&cause)?.into_untyped(),
        ];
        if let Some(cover) = context.custody_edep {
            use rtdb_fold_persisted::history::custody_edep::CustodyEdep;
            sections.push(Framed::encode(&CustodyEdep(cover))?.into_untyped());
        }
        let sections = rtdb_history::Entry::new(sections)?;
        let mut writers: Vec<_> = std::mem::take(&mut self.writers).into_values().collect();
        let bound = crate::multi::fork::restore_with(&self.home, &mut writers, registered, sections, |version| {
            let store = Arc::clone(&context.store);
            let database = context.database;
            let keys = keys.clone();
            async move { CollectionRecords::new(store.as_ref()).claim_log_tail(database, version.0, &keys).await }
        }).await;
        for writer in writers {
            self.writers.insert(writer.shard(), writer);
        }
        let bound = bound?;
        self.home.await_restore_applied(bound.through, DETECTION_INTERVAL).await?;
        // 5. Every owner's held answers before the record retire with home's (R42), and the root of roots names the caps.
        self.retire_held_answers(context.database, bound.through).await?;
        if let Err(error) = self.flush_all().await {
            tracing::warn!(code = %error.code.name, "The publish after a restore of shards did not finish; the next flush publishes the caps");
        }
        Ok(RestoredShards {
            restored: rtdb_writer::Restored { cap, at: home_root.through.0, root: home_root.root.digest, kept },
            marker: Some(bound.lsn),
            stamped_head: None,
            cut: Some((cut, cap)),
            undone: Some((cut, bound.through, undone_owners)),
            causes,
            certificate: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_names_only_the_predecessor_it_authenticated_on_the_version_line() {
        assert!(require_predecessor(None, None).is_ok(), "a first restore names none");
        assert!(require_predecessor(Some(Version(52)), Some(Version(52))).is_ok());
        for (folded, authenticated) in [(Some(Version(52)), None), (None, Some(Version(52))), (Some(Version(60)), Some(Version(52)))] {
            assert_eq!(require_predecessor(folded, authenticated).unwrap_err().code, crate::errors::RESTORE_PREDECESSOR);
        }
    }
}

/// A restore that undid nothing appended no marker.
pub(super) async fn ordered_context(
    core: &mut dyn rtdb_writer::runtime::LifecycleStream, head: HeadState, log: Arc<crate::SegmentHomeLog>,
) -> Result<RestoreContext> {
    let publication = core.flush_read().publications()?.publication();
    let predecessor = crate::multi::predecessor::resolve(core, head, log, &publication).await?;
    Ok(RestoreContext {
        database: core.database(),
        buffers: core.buffers(),
        memory: Arc::clone(core.memory()),
        publication,
        names: core.object_names().clone(),
        store: Arc::clone(core.unit_store()),
        commit_time: core.commit_time().await?,
        predecessor,
        custody_edep: None,
    })
}

pub(super) async fn publish_marker(core: &mut dyn rtdb_writer::runtime::LifecycleStream, restored: &RestoredShards) -> Result<()> {
    if let Some(at) = restored.marker {
        core.publish_restore_marker(at).await?;
    }
    Ok(())
}
