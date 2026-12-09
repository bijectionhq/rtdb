//! A follower's read across the logs of a stage-2 database (SHARD-v1 §4, §9 "Moving a shard to stage 2", V5, V7):
//! each stream is read from the log it lives in, home's through its `Stream` and its own above, and the streams are
//! merged by version up to the frontier through which every stream is proven complete.
//!
//! A follower sees only logs, so it proves a stream complete through `x` (V5) only by the stream's own frames or by a
//! fence: home appends a stream's frames, and a shard writer its own, only above its last (V1), so a frame at or above
//! `x` makes every lower version of the stream final; and a `Place` that bumps a shard's epoch (V9) is the fence below
//! which nothing of the old epoch lands. A version lease's void needs nothing more: once a new home took over, each
//! moved shard's beacon is a frame of its stream above every version of the old lease, so its head covers them.

use std::collections::BTreeMap;

use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord, XactOutcome}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version};

use super::port::CommittedFrame;

/// One stream as a follower read it, in version order, and the highest fence of its epochs that home's stream holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamRead {
    pub shard: ShardId,
    pub frames: Vec<CommittedFrame>,
    /// The version of the newest `Place` that bumped the shard's epoch, `Version(0)` with none.
    pub fenced_through: Version,
}

impl StreamRead {
    /// The version through which the stream is proven complete (V5): its last frame, or its newest fence.
    pub fn complete_through(&self) -> Version {
        self.frames.last().map_or(Version(0), |frame| frame.version).max(self.fenced_through)
    }
}

/// The streams merged by version up to `frontier`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FollowerMerge {
    /// The lowest version through which every stream is complete: a follower serves a read at it.
    pub frontier: Version,
    /// Every frame above `after` and at or below `frontier`, in version order, with its stream.
    pub frames: Vec<(ShardId, CommittedFrame)>,
}

impl FollowerMerge {
    /// The cross-shard writes of the merged frames (SHARD-v2 §4 X10), `(v, shard, share)` in version order of the
    /// decision `v`: each committed transaction once, every participant's share taken from the coordinator's `Xact`.
    /// A participant's own copy lies above the `Xact` on the version line, so it is never the source: a feed that took
    /// `p`'s writes from the copy would miss them while the copy is absent, and one that took them from both would
    /// emit them twice. A `Refuse` and a void carry none.
    pub fn shares(&self) -> Vec<(Version, ShardId, Vec<u8>)> {
        let mut shares = Vec::new();
        for (_, frame) in &self.frames {
            if let Record::Shard(ShardRecord::Xact { v, outcome: XactOutcome::Commit, writes, .. }) = &frame.record {
                shares.extend(writes.iter().filter(|write| !write.payload.is_empty())
                    .map(|write| (Version(*v), write.shard, write.payload.clone())));
            }
        }
        shares.sort_by_key(|(v, shard, _)| (*v, *shard));
        shares
    }
}

/// Merges `reads`, one per stream, home's among them, from above `after`. Refuses a stream out of version order, and
/// two streams holding one version: both break V1, which no follower repairs.
pub fn merge_streams(reads: &[StreamRead], after: Version) -> Result<FollowerMerge> {
    let frontier = reads.iter().map(StreamRead::complete_through).min().unwrap_or(after).max(after);
    let mut frames = Vec::new();
    for read in reads {
        if read.frames.windows(2).any(|pair| pair[0].version >= pair[1].version) {
            return Err(Anomaly::fault("rtdb/transaction-order", format!("Stream {} is out of version order", read.shard.0)));
        }
        frames.extend(read.frames.iter().filter(|frame| after < frame.version && frame.version <= frontier).map(|frame| (read.shard, frame.clone())));
    }
    frames.sort_by_key(|(_, frame)| frame.version);
    if frames.windows(2).any(|pair| pair[0].1.version == pair[1].1.version) {
        return Err(Anomaly::fault("rtdb/transaction-order", "Two streams hold one version"));
    }
    Ok(FollowerMerge { frontier, frames })
}

/// Each shard's newest fence in `home`, home's stream in version order: the version of the last `Place` that names a
/// shard under an epoch above the one it held. A `Place` that gives a shard places under its current epoch fences
/// nothing.
pub fn fences(home: &[CommittedFrame]) -> BTreeMap<ShardId, Version> {
    let mut epochs: BTreeMap<ShardId, u64> = BTreeMap::new();
    let mut fenced = BTreeMap::new();
    for frame in home {
        if let Record::Shard(ShardRecord::Place { shard, epoch, .. }) = &frame.record {
            if epochs.get(shard).is_some_and(|held| epoch > held) {
                fenced.insert(*shard, frame.version);
            }
            epochs.insert(*shard, *epoch);
        }
    }
    fenced
}

impl super::super::WriterCore {
    /// The assigned follower's merge of this database's streams across the logs they live in (SHARD-v1 §4, V5, §9
    /// "Moving a shard to stage 2"), from above `after`: home's stream and every stream still in home's log read from
    /// home's log, and each stream that moved to its own database read across home's log through its `Stream` and its
    /// own log, through a reader seat on it ([`super::ShardDatabases::reader`]). Each
    /// stream is proven complete by its own frames or by a `Place` that bumped its epoch ([`fences`]); a version lease's
    /// void counts as such a fence through the new home's beacon, a frame of every moved stream above the old lease, so
    /// it needs no record of its own. In stage 1 every stream is read from home's log, and at N = 1 home's alone.
    pub async fn follower_merge(&self, owner: &std::sync::Arc<()>, after: Version) -> Result<FollowerMerge> {
        let databases = self.shard_databases()?;
        self.follower_merge_with(owner, databases.as_ref(), after).await
    }

    /// [`Self::follower_merge`] with the shards' own databases read through `databases`.
    pub async fn follower_merge_with(
        &self, owner: &std::sync::Arc<()>, databases: &dyn super::ShardDatabases, after: Version,
    ) -> Result<FollowerMerge> {
        use super::StreamTail as _;
        let state = self.follower_state(owner)?;
        let placement = state.transactions.head().meta.shard_placement().clone();
        // Home's log read through the follower's seat, which appends nothing.
        let log = super::SegmentHomeLog::new(
            self.db_log.clone(), rtdb_value::coord::WriterEpoch(0), state.head,
        )?;
        let everything = Version(u64::MAX);
        // Every `Place` of home's stream, so each fence is found whatever `after` is.
        let home = log.tail(ShardId::HOME, Version(0), everything).await?;
        let fenced = fences(&home);
        let mut reads = vec![StreamRead {
            shard: ShardId::HOME, frames: home.into_iter().filter(|frame| frame.version > after).collect(), fenced_through: Version(0),
        }];
        let shards: Vec<ShardId> = placement.shards()
            .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()).collect();
        for shard in shards {
            let own = placement.stream_of(shard)
                .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A placed shard's stream lives in a database of its own"))?;
            let reader = databases.reader(own.database()).await?;
            let frames = super::own_tail(reader.as_ref(), shard, after, everything).await?;
            reads.push(StreamRead { shard, frames, fenced_through: fenced.get(&shard).copied().unwrap_or(Version(0)) });
        }
        merge_streams(&reads, after)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn;
    use rtdb_format::log_record::shard::{CopyKind, Share};

    fn frame(version: u64, record: ShardRecord) -> CommittedFrame {
        CommittedFrame::record(Version(version), Lsn(version), Record::Shard(record))
    }

    fn read(shard: u32, frames: Vec<CommittedFrame>) -> StreamRead {
        StreamRead { shard: ShardId(shard), frames, fenced_through: Version(0) }
    }

    /// X10: the transaction is emitted once, each participant's writes from the coordinator's `Xact`, whether or not the
    /// participant's copy is in yet.
    #[test]
    fn a_merge_takes_each_participants_writes_from_the_xact_once_with_or_without_its_copy() {
        let xact = frame(11, ShardRecord::Xact {
            v: 10, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit,
            writes: vec![Share { shard: ShardId(0), payload: vec![7] }, Share { shard: ShardId(1), payload: vec![8] }, Share { shard: ShardId(2), payload: vec![] }],
        });
        let copy = frame(12, ShardRecord::Copy { v: 10, kind: CopyKind::Xact { share: vec![7] } });
        let without = merge_streams(&[read(0, vec![]), read(1, vec![xact.clone()])], Version(0)).unwrap();
        assert_eq!(without.shares(), vec![(Version(10), ShardId(0), vec![7]), (Version(10), ShardId(1), vec![8])],
            "the participant's writes come from the Xact while its copy is absent");
        let with = merge_streams(&[read(0, vec![copy]), read(1, vec![xact])], Version(0)).unwrap();
        assert_eq!(with.shares(), without.shares(), "and once its copy is in, they are emitted once, not twice");
    }

    #[test]
    fn a_refused_transaction_feeds_nothing() {
        let refused = frame(11, ShardRecord::Xact {
            v: 10, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Refuse,
            writes: vec![Share { shard: ShardId(0), payload: vec![] }, Share { shard: ShardId(1), payload: vec![] }],
        });
        let merged = merge_streams(&[read(0, vec![]), read(1, vec![refused])], Version(0)).unwrap();
        assert!(merged.shares().is_empty());
    }
}
