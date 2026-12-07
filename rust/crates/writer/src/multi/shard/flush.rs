//! A shard's flush and the stage-1 trim of home's shared log (SHARD-v1 §8 "Flush" and "Trim, stage 1").
//!
//! - [`ShardFlush`] is the seam a shard's flush runs behind: before a merge whose receiver is past the giver's tail,
//!   before a fork or a restore takes every shard from its roots, and when a shard's own frames exceed its `U`.
//! - [`TrimLedger`] is home's account of its shared log: the log is trimmed below the minimum over shards of
//!   `replay_start`, the log position after the shard root's `through`, where a shard with no frame above its root
//!   counts as the log tail. A shard whose own frames above its root exceed `U` is flushed, and while the log above
//!   the minimum `replay_start` holds `2U` or more, frames of shards other than the laggard are refused `Overloaded`
//!   until the laggard's flush lands.
//! - [`TrimGate`] applies the ledger at home's port. Every writer of the runtime submits through it, home's own
//!   included, so the ledger counts every frame a writer appends; home's frames and a timed write's terminal are never
//!   refused. A terminal completes a write already admitted, and refusing it would free no log and leave its original
//!   pending, so the bound is `2U` plus one terminal frame per shard, each shard holding at most one pending original.
//!
//! At N = 1 none of it runs: the one stream's log is trimmed below its root as today.

use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use rtdb_format::log_record::{Record, shard::ShardId};
use rtdb_fold_persisted::pages::ShardRoot;
use rtdb_value::coord::WriterEpoch;
use rtdb_fold_persisted::table_catalog::pressure::{OVERLOADED_UNPUBLISHED_BYTES, WritePressure};
use rtdb_value::{error::{Anomaly, Result}, coord::{Lsn, Version}};

use super::{Bound, FrameBatch, Forwarded, GrantAsk, Granted, Reopened, ShardPort, ShardWriter, StreamRound};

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
}

impl TrimLedger {
    /// The ledger of a log whose next append lands at `tail`, every shard's `U` being `unpublished`.
    pub fn new(unpublished: u64, tail: Lsn) -> Self {
        Self { unpublished, tail, roots: BTreeMap::new(), frames: BTreeMap::new() }
    }

    /// Records that `shard`'s newest root covers the log through `through`. A root never moves back.
    pub fn rooted(&mut self, shard: ShardId, through: Lsn) {
        let root = self.roots.entry(shard).or_insert(through);
        *root = (*root).max(through);
    }

    /// Records a frame of `shard` of `bytes` bytes appended at `lsn`. A shard no root was recorded for replays from its
    /// first frame.
    pub fn appended(&mut self, shard: ShardId, lsn: Lsn, bytes: u64) {
        self.roots.entry(shard).or_insert(Lsn(lsn.0.saturating_sub(1)));
        self.frames.insert(lsn, (shard, bytes));
        self.tail = self.tail.max(Lsn(lsn.0.saturating_add(1)));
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

    /// The log position below which home's log may be trimmed: the minimum `replay_start` over shards.
    pub fn trim_point(&self) -> Lsn {
        self.roots.keys().map(|&shard| self.replay_start(shard)).min().unwrap_or(self.tail).min(self.tail)
    }

    /// The bytes of the log at and above the trim point.
    pub fn above(&self) -> u64 {
        self.frames.range(self.trim_point()..).map(|(_, (_, bytes))| *bytes).sum()
    }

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

    /// Whether home admits a frame of `shard`: always while the log above the trim point holds less than `2U`, and only
    /// the laggard's beyond that, so the laggard's flush can land. Home's own frames are admitted against home's own
    /// `U` at admission, as today, and are never refused here, so a global record never waits on a shard's flush.
    pub fn admit(&self, shard: ShardId) -> Result<()> {
        if shard == ShardId::HOME || self.above() < self.unpublished.saturating_mul(2) || self.laggard() == Some(shard) {
            return Ok(());
        }
        Err(WritePressure::UnpublishedBytes.into_anomaly_with(
            "home's shared log holds twice the unpublished bytes above the lagging shard's root; retry once its flush lands")
            .with_context("shard", shard.0.into()))
    }

    /// Forgets every frame below the trim point and returns it: home's log may be trimmed below it.
    pub fn trim(&mut self) -> Lsn {
        let point = self.trim_point();
        self.frames = self.frames.split_off(&point);
        point
    }
}

/// Home's port with stage-1 trim admission in front of it (SHARD-v1 §8): every appended frame is entered in the ledger,
/// and a shard's batch the ledger does not admit is refused `Overloaded` after its versions are released at home, so
/// they are holes and no one waits on them.
pub struct TrimGate {
    port: Arc<dyn ShardPort>,
    ledger: Mutex<TrimLedger>,
}

impl TrimGate {
    pub fn new(port: Arc<dyn ShardPort>, ledger: TrimLedger) -> Self { Self { port, ledger: Mutex::new(ledger) } }

    /// The ledger as it stands.
    pub fn ledger(&self) -> TrimLedger { self.lock().clone() }

    /// Records `root` as its shard's newest.
    pub fn rooted(&self, root: &ShardRoot) { self.lock().rooted(root.shard, root.through); }

    /// Records that `shard`'s newest root covers home's log through `through`: home's own root, which the root of roots
    /// does not list.
    pub fn rooted_at(&self, shard: ShardId, through: Lsn) { self.lock().rooted(shard, through); }

    /// The shards whose own frames above their roots exceed `U`, which flush before more is admitted.
    pub fn must_flush(&self) -> Vec<ShardId> { self.lock().must_flush() }

    /// Forgets every frame below the trim point and returns it ([`TrimLedger::trim`]): the log may be trimmed below it.
    pub fn trim(&self) -> Lsn { self.lock().trim() }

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
        let terminal = batch.frames.iter().all(|frame| matches!(frame.record, Record::Settle { .. } | Record::Refuse { .. }));
        let admitted = if terminal { Ok(()) } else { self.lock().admit(batch.shard) };
        if let Err(error) = admitted {
            let mut released = batch.released.clone();
            released.extend(batch.frames.iter().map(|frame| frame.version));
            let release = FrameBatch { frames: Vec::new(), released, ..batch };
            self.port.submit(release).await?;
            return Err(error);
        }
        let shard = batch.shard;
        let bytes = batch.frames.iter().map(|frame| frame.record.encode().map_or(0, |bytes| bytes.len() as u64)).sum();
        let bound = self.port.submit(batch).await?;
        if let Some(bound) = &bound {
            // A batch's bytes are entered at its last frame's log position, which over-counts the log above the trim
            // point where its frames straddle it, and never under-counts it.
            self.lock().appended(shard, Lsn(bound.lsn.0), bytes);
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
        assert_eq!(refused.code, OVERLOADED_UNPUBLISHED_BYTES);
        assert!(ledger.admit(ONE).is_ok(), "the laggard is admitted so its flush can land");
        assert!(ledger.admit(ShardId::HOME).is_ok(), "home's global records never wait on a shard's flush");

        ledger.rooted(ONE, Lsn(1));
        assert_eq!(ledger.trim_point(), Lsn(2));
        assert_eq!(ledger.above(), 90);
        assert!(ledger.admit(TWO).is_ok(), "the laggard's flush lands and the others are admitted again");
        assert!(ledger.must_flush().is_empty());
    }

    #[tokio::test]
    async fn past_two_u_a_terminal_reaches_home_and_another_frame_of_a_shard_but_the_laggard_does_not() {
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_fold_persisted::meta::FoldMeta;
        use super::super::{ShardFrame, in_memory_home};

        let (home, _log) = in_memory_home(WriterEpoch(7), FoldMeta::new([1; 16]));
        home.place(vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], ONE, 1).await.unwrap();
        home.place(vec![PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: Some([0xc0, 0, 0, 0]) }], TWO, 1).await.unwrap();
        let gate = TrimGate::new(Arc::clone(&home) as Arc<dyn ShardPort>, TrimLedger::new(100, Lsn(1)));
        {
            let mut ledger = gate.lock();
            ledger.appended(ONE, Lsn(1), 150);
            ledger.appended(TWO, Lsn(2), 60);
        }
        let batch = |record| FrameBatch {
            shard: TWO, epoch: 1, home_epoch: WriterEpoch(7), frames: vec![ShardFrame { version: Version(40), record }],
            released: Vec::new(), terms: Default::default(),
        };
        let refused = gate.submit(batch(Record::Beacon)).await.unwrap_err();
        assert_eq!(refused.code, OVERLOADED_UNPUBLISHED_BYTES, "a frame of a shard other than the laggard waits for its flush");
        // Home may refuse this terminal, which names a version it never granted, but the gate lets it through.
        let terminal = gate.submit(batch(Record::Settle { tx: Version(39) })).await;
        assert!(terminal.as_ref().err().is_none_or(|error| error.code != OVERLOADED_UNPUBLISHED_BYTES),
            "a terminal is never refused at the gate: {terminal:?}");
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
