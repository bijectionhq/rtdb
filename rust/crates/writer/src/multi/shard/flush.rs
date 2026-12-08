//! A shard's flush and the stage-1 trim of home's shared log (SHARD-v1 §8 "Flush" and "Trim, stage 1").
//!
//! - [`ShardFlush`] is the seam a shard's flush runs behind: before a merge whose receiver is past the giver's tail,
//!   before a fork or a restore takes every shard from its roots, and when a shard's own frames exceed its `U`.
//! - [`TrimLedger`] is home's account of its shared log: the log is trimmed below the minimum over shards of
//!   `replay_start`, the log position after the shard root's `through`, where a shard with no frame above its root
//!   counts as the log tail. A shard whose own frames above its root exceed `U` is flushed, and while the log above
//!   the minimum `replay_start` holds `2U` or more, the gate closes: frames of shards other than the laggard are refused
//!   `Overloaded`, and it stays closed until a trim brings the log back under `2U` (a root alone does not reopen it);
//!   the laggard itself lands one unchecked batch per round.
//! - [`TrimGate`] applies the ledger at home's port. Every writer of the runtime submits through it, home's own
//!   included, so the ledger counts every frame a writer appends. Home's data batches are checked against the cap and
//!   the fit like any shard's; only its control frames, which a round needs to make progress, are counted and never
//!   refused ([`is_control_batch`]).
//!
//! At N = 1 none of it runs: the one stream's log is trimmed below its root as today.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use rtdb_format::{log_record::shard::ShardId, schema::Schema};
use rtdb_fold_persisted::catalog::{ShardRoot, WritePressure};
use rtdb_value::coord::WriterEpoch;
use rtdb_value::{error::{Anomaly, Result}, coord::{Lsn, Version}};

use super::{Bound, SHARD_BATCH_TOO_LARGE, FrameBatch, Forwarded, GrantAsk, Granted, Reopened, ShardPort, ShardWriter, StreamRound};

/// Flushes one shard writer into its own catalog (SHARD-v1 §8 "Flush").
#[async_trait::async_trait]
pub trait ShardFlush: Send + Sync {
    /// Flushes `writer`'s live index through at least the version `through` into its catalog, named under its catalog
    /// id with its places' level-0 parts, publishes the root, rebases `writer` on it, and returns the root as the root
    /// of roots lists it: its frontier at or above `through`, and the log position its replay resumes after.
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot>;
}

/// Home's shared log as stage-1 trim sees it (SHARD-v1 §8): each shard's root position, and every frame's bytes at or
/// above the trim point, by log position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrimLedger {
    /// `U`, one shard's bound on its own frames above its root.
    unpublished: u64,
    /// The log position the next append lands at.
    tail: Lsn,
    /// Each shard's root `through`: the last log position its root covers.
    roots: BTreeMap<ShardId, Lsn>,
    /// Every frame at or above the trim point: its shard and its bytes.
    frames: BTreeMap<Lsn, (ShardId, u64)>,
    /// The control frames home appended since the last flush round ended ([`Self::control_appended`]).
    control: u64,
    /// The bytes of each shard's batch admitted and not yet appended or lost ([`Self::reserve_batch`]): admission
    /// answers against the frames above the trim point and these, so batches admitted at once do not each see an
    /// empty log.
    reserved: BTreeMap<ShardId, u64>,
    /// Whether the round's one unchecked batch was admitted ([`Self::reserve_batch`]): one per round for the whole gate,
    /// whichever shard is the laggard when it is asked, since the laggard can change within a round (a failed flush round
    /// raises a root and does not end it) and the bound covers one such batch.
    spent: bool,
    /// Whether the log above the trim point reached `2U` and no trim has brought it back under since: every admission
    /// but the laggard's one unchecked batch is refused while it holds ([`Self::admit`]). Only [`Self::commit_trim`] reopens it,
    /// so a round that ends past `2U` leaves it closed, and the next round's allowance is not added to an open log.
    closed: bool,
    /// The log position the log was last trimmed below, and the ledger forgot the frames below ([`Self::commit_trim`]).
    /// It moves only once the drop below it succeeded, so a failed round leaves it where it was and the ledger hides no
    /// frame the log still holds, however far the roots have raised [`Self::trim_point`].
    floor: Lsn,
}

impl TrimLedger {
    /// The ledger of a log whose next append lands at `tail`, every shard's `U` being `unpublished`.
    pub fn new(unpublished: u64, tail: Lsn) -> Self {
        Self { unpublished, tail, roots: BTreeMap::new(), frames: BTreeMap::new(), control: 0, reserved: BTreeMap::new(), spent: false, closed: false, floor: Lsn(0) }
    }

    /// Records that `shard`'s newest root covers the log through `through`. A root never moves back.
    pub fn rooted(&mut self, shard: ShardId, through: Lsn) {
        let root = self.roots.entry(shard).or_insert(through);
        *root = (*root).max(through);
    }

    /// Records a frame of `shard` of `bytes` bytes appended at `lsn` ([`Self::appended_batch`] of one frame).
    pub fn appended(&mut self, shard: ShardId, lsn: Lsn, bytes: u64) { self.appended_batch(shard, lsn, lsn, bytes); }

    /// Records a batch of `shard` of `bytes` bytes whose frames lie at `first` through `last` of home's log, entered at
    /// `last`. A shard no root was recorded for replays from its batch's first frame, so it is rooted just below it:
    /// the batch's earlier frames are not covered, and trim never passes them before the shard flushes.
    /// The batch's reservation ([`Self::reserve_batch`]) becomes the bytes counted: never both.
    pub fn appended_batch(&mut self, shard: ShardId, first: Lsn, last: Lsn, bytes: u64) {
        self.unreserve(shard, bytes);
        self.enter(shard, first, last, bytes);
    }

    /// Enters a frame or batch of `shard` in the log above the trim point. A reservation is not touched: the batch's own
    /// frames convert it ([`Self::appended_batch`]), and home's control frames hold none, so one landing never releases
    /// the reservation of a home data batch in flight.
    fn enter(&mut self, shard: ShardId, first: Lsn, last: Lsn, bytes: u64) {
        self.roots.entry(shard).or_insert(Lsn(first.0.saturating_sub(1)));
        self.frames.insert(last, (shard, bytes));
        self.tail = self.tail.max(Lsn(last.0.saturating_add(1)));
        if self.above() >= self.unpublished.saturating_mul(2) {
            self.closed = true;
        }
    }

    /// The bytes of `shard`'s own frames above its root.
    pub fn own_bytes(&self, shard: ShardId) -> u64 {
        let through = self.roots.get(&shard).copied().unwrap_or_default();
        self.frames.range(Lsn(through.0.saturating_add(1))..)
            .filter(|(_, (owner, _))| *owner == shard)
            .map(|(_, (_, bytes))| *bytes)
            .sum()
    }

    /// Where `shard`'s replay starts: the log position after its root's `through`, or the log tail when it has no frame
    /// above its root.
    pub fn replay_start(&self, shard: ShardId) -> Lsn {
        let through = self.roots.get(&shard).copied().unwrap_or_default();
        let after = Lsn(through.0.saturating_add(1));
        if self.frames.range(after..).any(|(_, (owner, _))| *owner == shard) { after } else { self.tail }
    }

    /// The log position below which home's log may be trimmed: the minimum `replay_start` over shards. A round's drop
    /// is made to it; the ledger's own trim point ([`Self::committed_trim`]) follows once the drop succeeded.
    pub fn trim_point(&self) -> Lsn {
        self.roots.keys().map(|&shard| self.replay_start(shard)).min().unwrap_or(self.tail).min(self.tail)
    }

    /// The bytes of the log at and above the position it was last trimmed below ([`Self::committed_trim`]): every frame
    /// the log still holds. A root that raises [`Self::trim_point`] frees none of them until the drop below it succeeded.
    pub fn above(&self) -> u64 {
        self.frames.range(self.floor..).map(|(_, (_, bytes))| *bytes).sum()
    }

    /// The log position the log was last trimmed below ([`Self::commit_trim`]): the ledger's trim point, which only a
    /// successful drop advances. [`Self::trim_point`] is the candidate the next round's drop is made to.
    pub fn committed_trim(&self) -> Lsn { self.floor }

    /// The shard whose replay starts lowest among those with frames above their root: the one holding the trim point.
    pub fn laggard(&self) -> Option<ShardId> {
        self.roots.keys().copied()
            .filter(|&shard| self.replay_start(shard) < self.tail)
            .min_by_key(|&shard| (self.replay_start(shard), shard))
    }

    /// The shards to flush: each whose own frames above its root exceed `U`, and the laggard while the log above the
    /// trim point holds `2U` or more, so the trim point moves and the shards refused meanwhile are admitted again.
    pub fn must_flush(&self) -> Vec<ShardId> {
        let laggard = if self.above() >= self.unpublished.saturating_mul(2) { self.laggard() } else { None };
        self.roots.keys().copied().filter(|&shard| self.own_bytes(shard) > self.unpublished || Some(shard) == laggard).collect()
    }

    /// Whether home admits a frame of `shard`: always until the log above the trim point holds `2U`, and then only the
    /// laggard's, once in a round ([`Self::reserve_batch`]), so the laggard's flush can land, until a trim
    /// ([`Self::commit_trim`]) brings the log back under `2U`: the gate stays closed while the log is above `2U`, though a root
    /// has since moved the trim point. Home's data batches are admitted like any shard's; its control frames do not come
    /// here: they are counted and never refused, so a global record never waits on a shard's flush.
    pub fn admit(&self, shard: ShardId) -> Result<()> {
        if !self.closed || self.exempt(shard) {
            return Ok(());
        }
        Err(WritePressure::UnpublishedBytes.into_anomaly_with(
            "home's shared log holds twice the unpublished bytes above the lagging shard's root; retry once its flush lands")
            .with_context("shard", shard.0.into()))
    }

    /// Whether `shard` holds the round's exemption: it is the laggard and the round has landed no unchecked batch yet,
    /// whichever shard's. The exemption is spent when a batch only it admits is reserved, and comes back when the round ends.
    fn exempt(&self, shard: ShardId) -> bool { self.laggard() == Some(shard) && !self.spent }

    /// `MAX_BATCH_BYTES`: the most bytes one shard batch may hold, `U`. Every request of a batch is admitted against
    /// the shard's `U` ([`UnpublishedBudget::admit`], held until the batch is absorbed), so what one batch holds never
    /// passes it; a batch that does is refused definitely at home's gate, where batches reach the ledger. With `2U` this
    /// bounds the log above the trim point by `2U` plus control frames, a segment's rollover and two batches: the one
    /// admitted over an empty log or by the laggard, and one admitted before another's frames were counted.
    pub fn max_batch_bytes(&self) -> u64 { self.batch_cap(MAX_FRAMES_PER_BATCH) }

    /// `CONTROL_FRAME_BYTES_MAX`: the bytes the control allowance counts one control frame at, the larger of the largest
    /// control frame seen (`largest_control_frame`) and [`Self::max_batch_bytes`]. An `Apply` appended for a participant
    /// carries a share bounded by its `Settle`, a frame of a batch under the batch cap, so a control frame can be as large as
    /// a batch though the frames a test or a run sees are small.
    pub fn control_frame_bytes_max(&self, largest_control_frame: u64) -> u64 {
        largest_control_frame.max(self.max_batch_bytes())
    }

    /// The most bytes a batch of `frames` frames may hold: its requests were admitted for `U` in all, and each frame's
    /// encoding adds at most [`FRAME_OVERHEAD_MAX_BYTES`].
    pub fn batch_cap(&self, frames: u64) -> u64 {
        self.unpublished.saturating_add(FRAME_OVERHEAD_MAX_BYTES.saturating_mul(frames))
    }

    /// Whether home admits a batch of `shard` of `bytes` bytes: [`Self::admit`], and a batch that does not fit is
    /// refused too, the log above the trim point plus its own bytes passing `2U`, unless nothing is above the trim point
    /// or the batch is the laggard's one unchecked batch of the round. Home's data batches are batches like any
    /// shard's: the cap and the fit apply to them. So an oversized batch does not overshoot `2U` by its own size while
    /// anything waits above the trim point, and it is not refused for good: it fits, or finds nothing above the trim
    /// point, once the laggard's flush lands and the log is trimmed, and is retried then, as the refusal says. The
    /// overshoot left is one batch: the one admitted over an empty log, and the laggard's one of the round: its next
    /// batches are refused, however many land before its flush does.
    pub fn admit_batch(&self, shard: ShardId, bytes: u64, frames: u64) -> Result<()> { self.admission(shard, bytes, frames).map(|_| ()) }

    /// [`Self::admit_batch`], answering whether the batch is admitted only by the laggard's exemption.
    fn admission(&self, shard: ShardId, bytes: u64, frames: u64) -> Result<bool> {
        if frames > MAX_FRAMES_PER_BATCH || bytes > self.batch_cap(frames) {
            return Err(Anomaly::incorrect(SHARD_BATCH_TOO_LARGE, "A shard's batch holds more bytes than MAX_BATCH_BYTES, which its admission to U never passes")
                .with_context("shard", shard.0.into()));
        }
        self.admit(shard)?;
        let held = self.above().saturating_add(self.reserved_bytes());
        if held == 0 || held.saturating_add(bytes) <= self.unpublished.saturating_mul(2) {
            return Ok(false);
        }
        if self.exempt(shard) {
            return Ok(true);
        }
        Err(WritePressure::UnpublishedBytes.into_anomaly_with(
            "the batch does not fit in the 2U that home's shared log may hold above the trim point; retry once the lagging shard's flush lands")
            .with_context("shard", shard.0.into()))
    }

    /// The bytes of the batches admitted and not yet appended or released.
    pub fn reserved_bytes(&self) -> u64 { self.reserved.values().fold(0, |sum, bytes| sum.saturating_add(*bytes)) }

    /// Admits a batch ([`Self::admit_batch`]) and reserves its bytes in the same step, under the ledger's lock: the
    /// next batch admitted sees them, so admission reserves before it answers. The reservation ends when the batch's
    /// frames are counted ([`Self::appended_batch`] converts it) or its [`Reservation`] is dropped, whatever the outcome.
    /// A batch admitted only by the laggard's exemption spends it: the laggard lands one unchecked batch per round.
    pub fn reserve_batch(&mut self, shard: ShardId, bytes: u64, frames: u64) -> Result<()> {
        let exempt = self.admission(shard, bytes, frames)?;
        if exempt {
            self.spent = true;
        }
        let reserved = self.reserved.entry(shard).or_default();
        *reserved = reserved.saturating_add(bytes);
        Ok(())
    }

    /// Releases up to `bytes` of `shard`'s reservation: what the frames counted did not convert.
    fn unreserve(&mut self, shard: ShardId, bytes: u64) {
        if let Some(reserved) = self.reserved.get_mut(&shard) {
            *reserved = reserved.saturating_sub(bytes);
            if *reserved == 0 {
                self.reserved.remove(&shard);
            }
        }
    }

    /// Records a control frame home appended ([`CONTROL_FRAMES_PER_ROUND`]): a frame of `shard` as [`Self::appended`]
    /// records one but holds no reservation, and one more of the round's control frames, which are counted and never refused.
    pub fn control_appended(&mut self, shard: ShardId, lsn: Lsn, bytes: u64) {
        self.enter(shard, lsn, lsn, bytes);
        self.control = self.control.saturating_add(1);
        debug_assert!(self.control <= CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES,
            "a round holds {} control frames, past the round's bound and one group", self.control);
    }

    /// The control frames home appended since the last round ended.
    pub fn control_frames(&self) -> u64 { self.control }

    /// The bytes of control frames a round allows: [`CONTROL_FRAMES_PER_ROUND`] and a group in flight
    /// ([`MAX_GROUP_FRAMES`]), each counted at [`Self::control_frame_bytes_max`].
    pub fn control_allowance_bytes(&self, largest_control_frame: u64) -> u64 {
        (CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES).saturating_mul(self.control_frame_bytes_max(largest_control_frame))
    }

    /// Whether the round's control frames reached [`CONTROL_FRAMES_PER_ROUND`]: home flushes and publishes its root, so
    /// the round ends and the count starts again. This is what keeps control frames within the bound the log above the
    /// trim point is held to, since they are never refused.
    pub fn control_due(&self) -> bool { self.control >= CONTROL_FRAMES_PER_ROUND }

    /// Ends a flush round: the control frames counted so far, and the root group the round appended, are the round's.
    pub fn end_round(&mut self) {
        self.control = 0;
        self.spent = false;
    }

    /// Forgets every frame below the trim point and returns it ([`Self::commit_trim`] at [`Self::trim_point`]): the
    /// log has been trimmed below it.
    pub fn trim(&mut self) -> Lsn {
        let point = self.trim_point();
        self.commit_trim(point);
        point
    }

    /// Records that the log was trimmed below `point`: the ledger forgets every frame below it and its trim point
    /// advances to it, and the gate reopens, here and only here, once the log above it is back under `2U`. Called only
    /// once the drop below `point` succeeded, so a failed round leaves the ledger's trim point where it was.
    pub fn commit_trim(&mut self, point: Lsn) {
        let point = point.max(self.floor);
        self.frames = self.frames.split_off(&point);
        self.floor = point;
        if self.above() < self.unpublished.saturating_mul(2) {
            self.closed = false;
        }
    }

    /// Whether the log above the trim point reached `2U` and no trim has brought it back under since: a trim is due.
    pub fn closed(&self) -> bool { self.closed }
}

/// Home's port with stage-1 trim admission in front of it (SHARD-v1 §8): every appended frame is entered in the ledger,
/// and a shard's batch the ledger does not admit is refused `Overloaded` after its versions are released at home, so
/// they are holes and no one waits on them.
pub struct TrimGate {
    port: Arc<dyn ShardPort>,
    ledger: Arc<Mutex<TrimLedger>>,
    /// Whether the port enters every frame it appends in the ledger itself ([`ShardPort::count_into`]).
    counted: bool,
}

/// A batch's reservation in the ledger, held from its admission to the outcome of its append: the frames counted
/// convert the bytes ([`TrimLedger::appended_batch`]), and dropping it releases whatever remains, on a refusal, an error, a
/// lost outcome and a dropped future alike, so a reservation is released once and never counted with its frames.
struct Reservation {
    ledger: Arc<Mutex<TrimLedger>>,
    shard: ShardId,
    bytes: u64,
}

impl Reservation {
    /// The reservation `reserve_batch` made for a batch of `shard` of `bytes` bytes.
    fn of(ledger: &Arc<Mutex<TrimLedger>>, shard: ShardId, bytes: u64) -> Self {
        Self { ledger: Arc::clone(ledger), shard, bytes }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.ledger.lock().unwrap_or_else(|error| error.into_inner()).unreserve(self.shard, self.bytes);
        }
    }
}

/// The control frames home appends in one flush round beyond what admission bounds: the root group (a `Publish` per
/// flushed table, a `SketchesDropped`, a `Beacon` and the `RootPublish`), the global records and the `recover_lost`
/// marker a round may carry, and the endings home appends for a participant. Home's control frames are counted in the
/// ledger and never refused, since a round needs them to make progress, so the log above the trim point stays within `2U`
/// plus this many frames of the largest size, and one segment's rollover. The bound is checked, not assumed:
/// [`TrimLedger::control_due`] asks home's flush once a round's control frames reach it ([`Sharded::must_flush`]), and
/// the flush ends the round ([`TrimGate::begin_trim`]), so a round holds this many plus what lands before the flush runs. Sixteen covers a round's root group over a
/// handful of tables with the few records and endings that accompany it.
pub const CONTROL_FRAMES_PER_ROUND: u64 = 16;

/// The most frames one group of home's log holds: today's group commit size, which `take_group` cuts a group to and
/// which home's exclusive root group is refused above. Control frames land in groups, and a group in flight when a
/// round reaches [`CONTROL_FRAMES_PER_ROUND`] still lands, so a round holds at most
/// `CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES` control frames before the flush the round asked ends it.
pub const MAX_GROUP_FRAMES: u64 = super::home::GROUP_FRAMES as u64;

/// The most bytes a frame's encoding may hold beyond the payload its request was admitted for
/// ([`rtdb_log::frame_header::FRAME_OVERHEAD_MAX`], derived from the frame format there).
pub const FRAME_OVERHEAD_MAX_BYTES: u64 = rtdb_log::frame_header::FRAME_OVERHEAD_MAX as u64;

/// The most frames one shard batch holds: a group's cap ([`MAX_GROUP_FRAMES`]), which today's group commit takes
/// requests by. A batch of more is refused definitely.
pub const MAX_FRAMES_PER_BATCH: u64 = MAX_GROUP_FRAMES;

/// Whether `batch` is made of home's control frames alone: its shard is home and every frame is one of the control
/// frames the ledger counts at their append ([`super::control::is_control_frame`]). A batch with one data frame is a data
/// batch, checked like any shard's.
pub(super) fn is_control_batch(batch: &FrameBatch) -> bool {
    batch.shard == ShardId::HOME && batch.frames.iter().all(|frame| super::control::is_control_frame(&frame.record, &frame.sections))
}

/// The bytes a batch counts in the ledger: its frames' ([`frame_bytes`]).
pub(super) fn batch_bytes(batch: &FrameBatch) -> u64 {
    batch.frames.iter().map(|frame| frame_bytes(&frame.record, &frame.sections)).sum()
}

/// The bytes a frame of `record` and `sections` counts in the ledger: the larger of its two encodings.
pub(super) fn frame_bytes(record: &rtdb_format::log_record::Record, sections: &rtdb_history::Entry) -> u64 {
    let record_bytes = record.encode().map_or(0, |bytes| bytes.len() as u64);
    let section_bytes = sections.encode().map_or(0, |bytes| bytes.len() as u64);
    record_bytes.max(section_bytes)
}

impl TrimGate {
    pub fn new(port: Arc<dyn ShardPort>, ledger: TrimLedger) -> Self {
        let ledger = Arc::new(Mutex::new(ledger));
        let counted = port.count_into(Arc::clone(&ledger));
        Self { port, ledger, counted }
    }

    /// The ledger as it stands.
    pub fn ledger(&self) -> TrimLedger { self.lock().clone() }

    /// Records `root` as its shard's newest.
    pub fn rooted(&self, root: &ShardRoot) { self.lock().rooted(root.shard, root.through); }

    /// Records that `shard`'s newest root covers home's log through `through`: home's own root, which the root of roots
    /// does not list.
    pub fn rooted_at(&self, shard: ShardId, through: Lsn) { self.lock().rooted(shard, through); }

    /// The shards whose own frames above their roots exceed `U`, which flush before more is admitted.
    pub fn must_flush(&self) -> Vec<ShardId> { self.lock().must_flush() }

    /// Ends the round and returns the trim point the log is to be trimmed below ([`TrimLedger::trim_point`]), the
    /// candidate of the round's drop. The ledger forgets nothing here: [`Self::commit_trim`] does, once the drop below it
    /// succeeded, so a round whose flush or publish failed leaves the ledger's trim point unchanged.
    pub fn begin_trim(&self) -> Lsn {
        let mut ledger = self.lock();
        ledger.end_round();
        ledger.trim_point()
    }

    /// Records that the log was trimmed below `point` ([`TrimLedger::commit_trim`]), after the drop below it succeeded.
    pub fn commit_trim(&self, point: Lsn) { self.lock().commit_trim(point); }

    /// Whether the gate is closed ([`TrimLedger::closed`]): a trim round is due even when no shard is due to flush, since
    /// only a trim reopens the gate.
    pub fn closed(&self) -> bool { self.lock().closed() }

    /// Whether the round's control frames reached [`CONTROL_FRAMES_PER_ROUND`] ([`TrimLedger::control_due`]).
    pub fn control_due(&self) -> bool { self.lock().control_due() }

    /// Flushes every writer in `writers` whose own frames above its root exceed `U`, through its applied version, and
    /// records each new root; returns them. Then home's log may be trimmed below [`TrimLedger::trim`].
    pub async fn enforce(&self, flush: &dyn ShardFlush, writers: &mut [ShardWriter]) -> Result<Vec<ShardRoot>> {
        let due = self.lock().must_flush();
        let mut roots = Vec::new();
        for writer in writers.iter_mut().filter(|writer| due.contains(&writer.shard())) {
            let through = writer.applied_through();
            let root = flush.flush(writer, through).await?;
            self.rooted(&root);
            roots.push(root);
        }
        Ok(roots)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TrimLedger> {
        self.ledger.lock().unwrap_or_else(|error| error.into_inner())
    }
}

#[async_trait::async_trait]
impl ShardPort for TrimGate {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.port.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        if batch.frames.is_empty() {
            return self.port.submit(batch).await;
        }
        if self.counted && is_control_batch(&batch) {
            // Home's control frames are counted by the port at their append and never refused or reserved.
            return self.port.submit(batch).await;
        }
        let reserved = self.lock().reserve_batch(batch.shard, batch_bytes(&batch), batch.frames.len() as u64);
        if let Err(error) = reserved {
            let mut released = batch.released.clone();
            released.extend(batch.frames.iter().map(|frame| frame.version));
            let release = FrameBatch { frames: Vec::new(), released, ..batch };
            self.port.submit(release).await?;
            return Err(error);
        }
        let _reservation = Reservation::of(&self.ledger, batch.shard, batch_bytes(&batch));
        let shard = batch.shard;
        let count = batch.frames.len() as u64;
        let bytes = batch.frames.iter().map(|frame| {
            let record_bytes = frame.record.encode().map_or(0, |bytes| bytes.len() as u64);
            let section_bytes = frame.sections.encode().map_or(0, |bytes| bytes.len() as u64);
            record_bytes.max(section_bytes)
        }).sum();
        let bound = self.port.submit(batch).await?;
        if let Some(bound) = bound.as_ref().filter(|_| !self.counted) {
            // A batch's bytes are entered at its last frame's log position, which over-counts the log above the trim
            // point where its frames straddle it, and never under-counts it.
            let last = Lsn(bound.lsn.0);
            let first = Lsn(last.0.saturating_sub(count.saturating_sub(1)));
            self.lock().appended_batch(shard, first, last, bytes);
        }
        Ok(bound)
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }

    fn witnessed_lower(&self) -> rtdb_value::timestamp::Timestamp { self.port.witnessed_lower() }

    fn lags(&self, shard: ShardId) -> bool { self.port.lags(shard) }
    fn is_marker(&self, version: Version) -> bool { self.port.is_marker(version) }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.port.reopen(shard, epoch, home_epoch, after, owed).await
    }

    async fn grant_slot(&self, ask: super::SlotAsk) -> Result<Granted> { self.port.grant_slot(ask).await }

    async fn slot_durable(&self, slot: Version) -> Result<()> { self.port.slot_durable(slot).await }

    async fn slot_end(&self, slot: Version) -> Result<super::SlotEnd> { self.port.slot_end(slot).await }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: ShardId = ShardId(1);
    const TWO: ShardId = ShardId(2);
    const UNPUBLISHED: rtdb_value::error::Overload = rtdb_value::error::Overload::UnpublishedBytes;

    #[test]
    fn trim_keeps_every_shard_s_replay_start_and_an_idle_shard_counts_as_the_tail() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        ledger.rooted(ShardId::HOME, Lsn(0));
        ledger.rooted(ONE, Lsn(0));
        ledger.appended(ShardId::HOME, Lsn(1), 10);
        ledger.appended(ONE, Lsn(2), 30);
        ledger.appended(ShardId::HOME, Lsn(3), 10);
        assert_eq!(ledger.trim_point(), Lsn(1));
        assert_eq!(ledger.above(), 50);

        ledger.rooted(ShardId::HOME, Lsn(3));
        assert_eq!(ledger.replay_start(ShardId::HOME), Lsn(4), "a shard with no frame above its root counts as the tail");
        assert_eq!(ledger.trim_point(), Lsn(1), "shard 1 still replays from after its root");
        assert_eq!(ledger.trim(), Lsn(1));

        ledger.rooted(ONE, Lsn(2));
        assert_eq!(ledger.trim_point(), Lsn(4));
        assert_eq!(ledger.trim(), Lsn(4));
        assert_eq!(ledger.above(), 0);
        ledger.rooted(ONE, Lsn(1));
        assert_eq!(ledger.replay_start(ONE), Lsn(4), "a root never moves back");
    }

    /// Each flush round trims home's log below the ledger's trim point ([`Sharded::trim_home_log`]): an idle shard
    /// holding old frames holds the trim point back while the others flush, and the round after it flushes trims.
    #[test]
    fn home_s_log_stays_within_two_u_across_rounds_while_a_lagging_idle_shard_holds_the_trim_point_back() {
        let unpublished = 100;
        let frame = 30;
        let mut ledger = TrimLedger::new(unpublished, Lsn(1));
        for shard in [ShardId::HOME, ONE, TWO] {
            ledger.rooted(shard, Lsn(0));
        }
        ledger.appended(ONE, Lsn(1), frame);
        let mut lsn = 2;
        for round in 0..20u64 {
            let shard = if round % 2 == 0 { TWO } else { ShardId::HOME };
            if ledger.admit(shard).is_ok() {
                ledger.appended(shard, Lsn(lsn), frame);
                lsn += 1;
            }
            // The round flushes the shards over U, never the laggard under U: it is idle, so it holds the point.
            for due in ledger.must_flush() {
                if due != ONE {
                    ledger.rooted(due, Lsn(lsn - 1));
                }
            }
            assert_eq!(ledger.trim(), Lsn(1), "round {round}: the idle shard's frame holds the trim point back");
            assert!(ledger.above() <= 2 * unpublished + frame, "round {round}: {} bytes above the trim point", ledger.above());
        }
        assert!(ledger.must_flush().contains(&ONE), "past 2U the laggard is flushed");
        for shard in [ShardId::HOME, ONE, TWO] {
            ledger.rooted(shard, Lsn(lsn - 1));
        }
        assert_eq!(ledger.trim(), Lsn(lsn), "the round after the laggard flushed trims to the tail");
        assert_eq!(ledger.above(), 0, "nothing stays above the trim point once every shard is rooted at the tail");
    }

    /// Home's control frames are counted and never refused, and a round that holds [`CONTROL_FRAMES_PER_ROUND`] of them
    /// asks home's flush, whose trim ends the round: no round holds more than the constant while the flush is run when
    /// asked, the root group the flush appends included.
    #[test]
    fn control_frames_per_round_stay_within_the_constant_when_the_asked_flush_runs() {
        let mut ledger = TrimLedger::new(1 << 20, Lsn(1));
        ledger.rooted(ShardId::HOME, Lsn(0));
        let mut lsn = 1;
        let mut rounds = 0;
        for step in 0..200u64 {
            // A mix of home's control frames: global records, a lost marker, endings on a participant's behalf.
            ledger.control_appended(ShardId::HOME, Lsn(lsn), 10 + step % 3);
            lsn += 1;
            assert_eq!(ledger.reserved_bytes(), 0, "control frames hold no reservation");
            if ledger.control_due() {
                assert_eq!(ledger.control_frames(), CONTROL_FRAMES_PER_ROUND, "the flush is asked at the bound");
                // The flush's root group: counted as control frames too, then the trim ends the round.
                for _ in 0..3 {
                    ledger.control_appended(ShardId::HOME, Lsn(lsn), 10);
                    lsn += 1;
                }
                ledger.rooted(ShardId::HOME, Lsn(lsn - 1));
                assert!(ledger.control_frames() <= CONTROL_FRAMES_PER_ROUND + 3);
                ledger.end_round();
                ledger.trim();
                rounds += 1;
            }
            assert!(ledger.control_frames() <= CONTROL_FRAMES_PER_ROUND, "step {step}: {} control frames", ledger.control_frames());
        }
        assert!(rounds > 0, "a long run of control frames asks flush rounds");
    }

    /// A batch counts its own bytes against `2U`: past it, while anything is above the trim point, a shard's batch that
    /// does not fit is refused, and an oversized one is admitted once nothing is above the trim point, so it is never
    /// refused for good.
    #[test]
    fn a_batch_past_u_is_refused_and_one_that_does_not_fit_waits_for_the_trim() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        for shard in [ShardId::HOME, ONE, TWO] {
            ledger.rooted(shard, Lsn(0));
        }
        assert_eq!(ledger.batch_cap(1), 100 + FRAME_OVERHEAD_MAX_BYTES, "a batch is at most U and its frames' encoding overhead");
        assert_eq!(ledger.admit_batch(TWO, 1, MAX_FRAMES_PER_BATCH + 1).unwrap_err().code, SHARD_BATCH_TOO_LARGE, "a batch of too many frames is refused");
        assert_eq!(ledger.admit_batch(TWO, ledger.batch_cap(1) + 1, 1).unwrap_err().code, SHARD_BATCH_TOO_LARGE, "a batch past its cap is refused for good");
        assert_eq!(ledger.admit_batch(ShardId::HOME, ledger.batch_cap(1) + 1, 1).unwrap_err().code, SHARD_BATCH_TOO_LARGE,
            "home's data batch is held to the cap like any shard's");
        assert!(ledger.admit_batch(ShardId::HOME, 100, 1).is_ok(), "over an empty log home's batch of U is admitted");
        assert!(ledger.admit_batch(TWO, 100, 1).is_ok(), "over an empty log a batch of U is admitted");
        ledger.appended(ONE, Lsn(1), 120);
        ledger.appended(TWO, Lsn(2), 30);
        assert!(ledger.admit(TWO).is_ok(), "150 bytes above the trim point is under 2U");
        assert!(ledger.admit_batch(TWO, 50, 1).is_ok(), "150 + 50 fits in 2U");
        let refused = ledger.admit_batch(TWO, 51, 1).unwrap_err();
        assert_eq!(refused.overload(), Some(UNPUBLISHED), "150 + 51 does not fit: the batch's own bytes count");
        assert!(ledger.admit_batch(ONE, 100, 1).is_ok(), "the laggard's batch is admitted so its flush can land");
        let mut reserving = ledger.clone();
        assert!(reserving.reserve_batch(ONE, 100, 1).is_ok(), "the laggard's one unchecked batch of the round is reserved");
        assert!(reserving.admit_batch(ONE, 100, 1).is_err(), "and its next one is refused, not admitted unchecked");
        assert!(ledger.admit_batch(ShardId::HOME, 50, 1).is_ok(), "150 + 50 fits in 2U for home's data batch too");
        assert_eq!(ledger.admit_batch(ShardId::HOME, 51, 1).unwrap_err().overload(), Some(UNPUBLISHED),
            "home's data batch that does not fit is refused like any shard's");
        assert!(ledger.above() + ledger.max_batch_bytes() <= 2 * 100 + 2 * ledger.max_batch_bytes(), "the bound is 2U and two batches");

        ledger.rooted(ONE, Lsn(1));
        ledger.rooted(TWO, Lsn(2));
        ledger.rooted(ShardId::HOME, Lsn(2));
        ledger.trim();
        assert!(ledger.admit_batch(TWO, 100, 1).is_ok(), "once the log is trimmed the largest batch is retried and admitted");
    }

    /// Shards admitted before any appends do not each see an empty log: each admission reserves its bytes, so the
    /// next one answers against them, and the overshoot at most two batches.
    #[test]
    fn shards_admitted_at_once_see_each_other_s_reservations() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        let shards = [ONE, TWO, ShardId(3), ShardId(4), ShardId(5)];
        for shard in shards {
            ledger.rooted(shard, Lsn(0));
        }
        let admitted = shards.iter().filter(|shard| ledger.reserve_batch(**shard, 100, 1).is_ok()).count() as u64;
        assert_eq!(admitted, 2, "the third batch finds the first two reserved");
        assert_eq!(ledger.reserved_bytes(), 200);
        assert!(ledger.reserved_bytes() <= 2 * 100 + 2 * ledger.max_batch_bytes());
        assert_eq!(ledger.control_frame_bytes_max(1), ledger.max_batch_bytes(), "a small control frame is counted at a batch's size");
        assert_eq!(ledger.control_allowance_bytes(1), (CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES) * ledger.max_batch_bytes());
        assert_eq!(ledger.reserve_batch(ShardId(3), 100, 1).unwrap_err().overload(), Some(UNPUBLISHED));
    }

    /// The laggard lands one unchecked batch per round: its flush runs asynchronously, so while it is slow every
    /// further batch of the laggard is checked like any shard's, and refused once the log above the trim point is full.
    /// The round's end gives the exemption back.
    #[test]
    fn a_laggard_with_a_slow_flush_lands_one_unchecked_batch_per_round() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        for shard in [ONE, TWO] {
            ledger.rooted(shard, Lsn(0));
        }
        ledger.appended(ONE, Lsn(1), 120);
        ledger.appended(TWO, Lsn(2), 80);
        assert_eq!(ledger.laggard(), Some(ONE));
        assert!(ledger.reserve_batch(ONE, 100, 1).is_ok(), "the laggard's first batch passes the fit check unchecked");
        let second = ledger.reserve_batch(ONE, 100, 1).unwrap_err();
        assert_eq!(second.overload(), Some(UNPUBLISHED), "its second batch of the round is refused, retryably");
        assert_eq!(ledger.reserved_bytes(), 100, "the refused batch reserved nothing");
        assert!(ledger.reserve_batch(ONE, 1, 1).is_err(), "a small one is refused too while the log is past 2U");

        ledger.end_round();
        assert!(ledger.reserve_batch(ONE, 100, 1).is_ok(), "the next round gives the laggard its one unchecked batch back");
    }

    /// Home's data batches are checked like any shard's: over the cap they are refused for good, and past 2U they wait for
    /// the trim. Its control frames hold no reservation, and landing one never releases a data batch's.
    #[test]
    fn home_s_data_batches_pass_the_cap_and_the_fit_check_and_its_control_frames_hold_no_reservation() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        for shard in [ShardId::HOME, ONE] {
            ledger.rooted(shard, Lsn(0));
        }
        assert_eq!(ledger.reserve_batch(ShardId::HOME, ledger.batch_cap(1) + 1, 1).unwrap_err().code, SHARD_BATCH_TOO_LARGE,
            "a home data batch over the cap is refused");
        assert_eq!(ledger.reserve_batch(ShardId::HOME, 1, MAX_FRAMES_PER_BATCH + 1).unwrap_err().code, SHARD_BATCH_TOO_LARGE,
            "and one of too many frames");
        ledger.reserve_batch(ShardId::HOME, 80, 1).unwrap();
        assert_eq!(ledger.reserved_bytes(), 80, "a home data batch is reserved like any shard's");
        ledger.control_appended(ShardId::HOME, Lsn(1), 30);
        assert_eq!(ledger.reserved_bytes(), 80, "a control frame landing releases no reservation");
        ledger.appended(ShardId::HOME, Lsn(2), 80);
        assert_eq!(ledger.reserved_bytes(), 0, "the data batch's frames convert its reservation");
        assert_eq!(ledger.above(), 110);

        ledger.rooted(ShardId::HOME, Lsn(2));
        ledger.appended(ONE, Lsn(3), 90);
        assert_eq!(ledger.laggard(), Some(ONE));
        assert_eq!(ledger.reserve_batch(ShardId::HOME, 1, 1).unwrap_err().overload(), Some(UNPUBLISHED),
            "past 2U a home data batch that is not the laggard's is refused");
    }

    /// The gate stays closed while the log is above 2U: past it only the trim reopens the gate, not a root that moves the
    /// trim point, and a trim that leaves the log at 2U or more leaves it closed.
    #[test]
    fn the_gate_stays_closed_above_2u_until_a_trim_brings_the_log_back_under() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        for shard in [ONE, TWO] {
            ledger.rooted(shard, Lsn(0));
        }
        ledger.appended(ONE, Lsn(1), 120);
        ledger.appended(TWO, Lsn(2), 100);
        ledger.appended(TWO, Lsn(3), 100);
        assert!(ledger.closed());
        assert_eq!(ledger.admit(TWO).unwrap_err().overload(), Some(UNPUBLISHED));

        ledger.rooted(ONE, Lsn(1));
        assert_eq!(ledger.above(), 200, "the root moved the trim point, and the log above it is 2U");
        assert_eq!(ledger.admit(TWO).unwrap_err().overload(), Some(UNPUBLISHED), "a root alone does not reopen the gate");
        assert_eq!(ledger.trim(), Lsn(2));
        assert!(ledger.closed(), "a trim that leaves 2U above the trim point leaves the gate closed");
        assert!(ledger.admit(TWO).is_err());

        ledger.rooted(TWO, Lsn(3));
        assert_eq!(ledger.admit(TWO).unwrap_err().overload(), Some(UNPUBLISHED), "still closed until the trim lands");
        ledger.trim();
        assert!(!ledger.closed());
        assert!(ledger.admit(TWO).is_ok(), "once a trim brings the log under 2U the gate reopens");
    }

    /// A failed round leaves the ledger's trim point unchanged: the roots raise the candidate, which the round's drop is made
    /// to, but the ledger forgets no frame, advances no trim point and reopens no gate until the drop succeeded.
    #[test]
    fn a_round_that_did_not_drop_leaves_the_ledger_s_trim_point_unchanged() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        for shard in [ONE, TWO] {
            ledger.rooted(shard, Lsn(0));
        }
        ledger.appended(ONE, Lsn(1), 120);
        ledger.appended(TWO, Lsn(2), 100);
        assert!(ledger.closed());
        ledger.rooted(ONE, Lsn(1));
        ledger.rooted(TWO, Lsn(2));
        assert_eq!(ledger.trim_point(), Lsn(3), "the roots raised the candidate");
        assert_eq!(ledger.committed_trim(), Lsn(0), "but the ledger's trim point has not moved: no drop succeeded");
        assert_eq!(ledger.above(), 220, "and the ledger still counts every frame the log holds");
        assert!(ledger.closed() && ledger.admit(TWO).is_err(), "the gate stays closed");

        ledger.commit_trim(Lsn(3));
        assert_eq!(ledger.committed_trim(), Lsn(3), "the drop succeeded: the trim point advances");
        assert_eq!(ledger.above(), 0);
        assert!(!ledger.closed());
        ledger.commit_trim(Lsn(2));
        assert_eq!(ledger.committed_trim(), Lsn(3), "a trim point never moves back");
    }

    #[tokio::test]
    async fn the_gate_begins_a_trim_without_advancing_the_ledger_and_commits_it_after_the_drop() {
        use rtdb_fold_persisted::history::DbHead;
        use super::super::in_memory_home;

        let (home, _log) = in_memory_home(WriterEpoch(7), DbHead::genesis([1; 16]));
        let gate = TrimGate::new(Arc::clone(&home) as Arc<dyn ShardPort>, TrimLedger::new(100, Lsn(1)));
        {
            let mut ledger = gate.lock();
            ledger.rooted(ONE, Lsn(0));
            ledger.appended(ONE, Lsn(1), 120);
            ledger.appended(ONE, Lsn(2), 100);
        }
        gate.rooted_at(ONE, Lsn(2));
        assert_eq!(gate.begin_trim(), Lsn(3));
        assert_eq!(gate.ledger().committed_trim(), Lsn(0), "begun, not committed: a failed drop leaves it here");
        assert_eq!(gate.ledger().above(), 220);
        gate.commit_trim(Lsn(3));
        assert_eq!(gate.ledger().committed_trim(), Lsn(3));
        assert_eq!(gate.ledger().above(), 0);
    }

    /// An own log's gate counts only frames its own log holds: closed over its own frames, it asks its shard's flush, and the
    /// shard's root of its own log and the trim after it reopen it, with a real drop. A root naming a position of home's log
    /// is not the own gate's ([`Sharded::root_in_own_log`]): recorded there it would cover every own frame below that
    /// position and leave the gate closed with nothing of its own to flush.
    #[test]
    fn an_own_gate_closed_over_its_own_frames_reopens_once_its_own_root_lands() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        ledger.appended(ONE, Lsn(1), 120);
        ledger.appended(ONE, Lsn(2), 100);
        assert!(ledger.closed());
        assert_eq!(ledger.must_flush(), vec![ONE], "the own gate asks its shard's flush");

        let mut misrooted = ledger.clone();
        misrooted.rooted(ONE, Lsn(900));
        assert_eq!(misrooted.own_bytes(ONE), 0, "a root at a position of home's log covers frames of the own log it does not hold");
        assert!(misrooted.must_flush().is_empty() && misrooted.closed(), "so the gate would stay closed and ask nothing");

        ledger.rooted(ONE, Lsn(2));
        assert_eq!(ledger.trim_point(), Lsn(3));
        assert!(ledger.closed(), "the root alone does not reopen the gate");
        assert_eq!(ledger.trim(), Lsn(3));
        assert!(!ledger.closed(), "the trim after the own root does");
    }

    /// A round lands at most one unchecked batch whatever its shard: the laggard changes within the round (a failed flush
    /// round raised a root without ending it), and the new laggard's batch is refused Busy until the round ends, then admitted.
    #[test]
    fn a_round_lands_one_unchecked_batch_even_when_the_laggard_changes_mid_round() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        for shard in [ONE, TWO] {
            ledger.rooted(shard, Lsn(0));
        }
        ledger.appended(ONE, Lsn(1), 120);
        ledger.appended(TWO, Lsn(2), 100);
        assert_eq!(ledger.laggard(), Some(ONE));
        assert!(ledger.reserve_batch(ONE, 100, 1).is_ok(), "the first laggard's batch is the round's unchecked one");

        // A failed trim round: shard 1's flush landed and raised its root, but the round did not end.
        ledger.rooted(ONE, Lsn(1));
        assert_eq!(ledger.laggard(), Some(TWO), "the laggard changed within the round");
        assert_eq!(ledger.reserve_batch(TWO, 100, 1).unwrap_err().overload(), Some(UNPUBLISHED),
            "the second laggard's batch is refused Busy: the round's exemption is spent");
        assert_eq!(ledger.reserved_bytes(), 100, "the refusal reserved nothing");

        ledger.end_round();
        assert!(ledger.reserve_batch(TWO, 100, 1).is_ok(), "once the round ends the new laggard is admitted");
    }

    /// A reservation is released once, whatever the outcome, and counted frames convert it instead of adding to it.
    #[test]
    fn a_reservation_is_released_on_a_lost_outcome_and_converted_by_counted_frames() {
        let ledger = Arc::new(Mutex::new(TrimLedger::new(100, Lsn(1))));
        ledger.lock().unwrap().rooted(ONE, Lsn(0));
        ledger.lock().unwrap().reserve_batch(ONE, 80, 1).unwrap();
        let lost = Reservation::of(&ledger, ONE, 80);
        assert_eq!(ledger.lock().unwrap().reserved_bytes(), 80);
        drop(lost);
        assert_eq!(ledger.lock().unwrap().reserved_bytes(), 0, "a lost outcome releases the reservation");

        ledger.lock().unwrap().reserve_batch(ONE, 80, 1).unwrap();
        let landed = Reservation::of(&ledger, ONE, 80);
        ledger.lock().unwrap().appended_batch(ONE, Lsn(1), Lsn(2), 80);
        assert_eq!(ledger.lock().unwrap().reserved_bytes(), 0, "the counted frames converted the reservation");
        assert_eq!(ledger.lock().unwrap().above(), 80, "and the bytes are counted once");
        drop(landed);
        assert_eq!(ledger.lock().unwrap().above(), 80, "releasing the converted reservation changes nothing");
        assert_eq!(ledger.lock().unwrap().reserved_bytes(), 0);
    }

    #[test]
    fn an_unrooted_shard_is_rooted_below_its_batch_s_first_frame_so_trim_leaves_the_whole_batch_replayable() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        ledger.appended_batch(ONE, Lsn(1), Lsn(3), 30);
        assert_eq!(ledger.replay_start(ONE), Lsn(1), "the shard replays from its batch's first frame");
        assert_eq!(ledger.own_bytes(ONE), 30);
        assert_eq!(ledger.trim_point(), Lsn(1));
        assert_eq!(ledger.trim(), Lsn(1), "a trim passes none of the three frames");
        assert_eq!(ledger.above(), 30);

        ledger.rooted(ONE, Lsn(3));
        assert_eq!(ledger.trim(), Lsn(4), "once the shard's root covers the batch, the trim passes it");
    }

    #[test]
    fn a_shard_over_u_is_flushed_and_past_2u_only_the_laggard_is_admitted() {
        let mut ledger = TrimLedger::new(100, Lsn(1));
        ledger.appended(ONE, Lsn(1), 120);
        ledger.appended(TWO, Lsn(2), 70);
        assert_eq!(ledger.must_flush(), vec![ONE]);
        assert_eq!(ledger.laggard(), Some(ONE));
        assert!(ledger.admit(TWO).is_ok(), "190 bytes above the trim point is under 2U");

        ledger.appended(TWO, Lsn(3), 20);
        let refused = ledger.admit(TWO).unwrap_err();
        assert_eq!(refused.overload(), Some(UNPUBLISHED));
        assert!(ledger.admit(ONE).is_ok(), "the laggard is admitted so its flush can land");
        assert!(ledger.admit(ShardId::HOME).is_err(), "home's data batches wait like any shard's: its control frames never come to the gate");

        ledger.rooted(ONE, Lsn(1));
        assert_eq!(ledger.trim_point(), Lsn(2));
        assert_eq!(ledger.above(), 90);
        assert!(ledger.admit(TWO).is_err(), "the laggard's flush landed, but the gate stays closed until a trim");
        assert_eq!(ledger.trim(), Lsn(2));
        assert!(ledger.admit(TWO).is_ok(), "the trim follows the flush and the others are admitted again");
        assert!(ledger.must_flush().is_empty());
    }

    #[tokio::test]
    async fn past_two_u_the_laggard_and_home_reach_home_and_another_shard_does_not() {
        use rtdb_format::log_record::{Record, shard::PlaceRange};
        use rtdb_fold_persisted::history::DbHead;
        use super::super::{ShardFrame, in_memory_home};

        let (home, _log) = in_memory_home(WriterEpoch(7), DbHead::genesis([1; 16]));
        home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ONE, 1).await.unwrap();
        home.place(vec![PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: Some([0xc0, 0, 0, 0]) }], TWO, 1).await.unwrap();
        let gate = TrimGate::new(Arc::clone(&home) as Arc<dyn ShardPort>, TrimLedger::new(100, Lsn(1)));
        {
            let mut ledger = gate.lock();
            ledger.appended(ONE, Lsn(1), 150);
            ledger.appended(TWO, Lsn(2), 60);
        }
        let batch = |shard, epoch, record| FrameBatch {
            shard, epoch, home_epoch: WriterEpoch(7), frames: vec![ShardFrame::record(Version(40), record)],
            released: Vec::new(), terms: Default::default(),
        };
        let refused = gate.submit(batch(TWO, 1, Record::Beacon)).await.unwrap_err();
        assert_eq!(refused.overload(), Some(UNPUBLISHED), "a frame of a shard other than the laggard waits for its flush");
        let laggard = gate.submit(batch(ONE, 1, Record::Beacon)).await;
        assert!(laggard.as_ref().err().is_none_or(|error| error.overload() != Some(UNPUBLISHED)),
            "the laggard is never refused at the gate: {laggard:?}");
        let home_batch = batch(ShardId::HOME, 7, Record::Beacon);
        let control = is_control_batch(&home_batch);
        let home_frame = gate.submit(home_batch).await;
        if control {
            assert!(home_frame.as_ref().err().is_none_or(|error| error.overload() != Some(UNPUBLISHED)),
                "home's control frames are never refused at the gate: {home_frame:?}");
        } else {
            assert_eq!(home_frame.unwrap_err().overload(), Some(UNPUBLISHED), "home's data batch waits for the flush like any shard's");
        }
    }

    /// The trim bound: whatever order shards append in, with each shard over `U`, and the laggard past `2U`, flushed
    /// before the next frame, the log above the trim point never holds more than `2U` plus one frame.
    #[test]
    fn the_log_above_the_trim_point_stays_within_two_u_and_one_frame() {
        let unpublished = 100;
        let frame = 30;
        let mut ledger = TrimLedger::new(unpublished, Lsn(1));
        let shards = [ShardId::HOME, ONE, TWO, ShardId(3)];
        for shard in shards {
            ledger.rooted(shard, Lsn(0));
        }
        let mut lsn = 1;
        for step in 0..400u64 {
            let shard = shards[usize::try_from((step * 7 + step / 3) % 4).unwrap()];
            if ledger.admit(shard).is_ok() {
                ledger.appended(shard, Lsn(lsn), frame);
                lsn += 1;
            }
            assert!(ledger.above() <= 2 * unpublished + frame, "step {step}: {} bytes above the trim point", ledger.above());
            loop {
                let due = ledger.must_flush();
                if due.is_empty() {
                    break;
                }
                for shard in due {
                    ledger.rooted(shard, Lsn(lsn - 1));
                }
            }
            ledger.trim();
            assert!(ledger.must_flush().is_empty() && ledger.above() < 2 * unpublished);
        }
    }
}
