//! A follower's read across the logs of a stage-2 database (SHARD-v1 §4, §9 "Moving a shard to stage 2", V5', V7):
//! each stream is read from the log it lives in, home's through its `Stream` and its own above, and the streams are
//! merged by version up to the frontier through which every stream is proven complete.
//!
//! A follower sees only logs, so it proves a stream complete through `v` (V5', SHARD-v2 §3) from home's Marks: the
//! earliest Mark with `w ≥ v` lists the last version granted to each shard, and a shard is complete through `v` iff it
//! has a frame at or above `min(last_grant, v)`, or is fenced past it ([`fences`]). Home appends a stream's frames, and a
//! shard writer its own, only above its last (V1), so such a frame makes every lower version of the stream final, and a
//! `Place` that bumps a shard's epoch (V9) is the fence below which nothing of the old epoch lands. A new home's beacon
//! is a frame of every moved stream above the old lease. No idle shard writes anything for a follower: with no Mark at
//! or above `v` the frontier stops below it.

use crate::HeadPlacement as _;
use std::collections::BTreeMap;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord, XactOutcome};
use rtdb_value::{error::{Anomaly, Result}, coord::Version};

use crate::multi::passive::marks::{MarkVector, Marks};
use crate::multi::own::own_db::OwnDbCore as _;
use crate::CommittedFrame;

/// One stream as a follower read it, in version order, and the highest fence of its epochs that home's stream holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamRead {
    pub shard: ShardId,
    pub frames: Vec<CommittedFrame>,
    /// The version of the newest `Place` that bumped the shard's epoch, `Version(0)` with none.
    pub fenced_through: Version,
}

impl StreamRead {
    /// The version the stream reaches (V5'): the version of its last frame, or of its newest fence. A shard is complete
    /// through `v` once it reaches `min(last_grant, v)`. A Mark is no frame of home's: the Mark that lists home at `v`
    /// must not stand in for the copy it waits for.
    pub fn reached(&self) -> Version {
        let last = self.frames.iter().rev().find(|frame| !matches!(&frame.record, Record::Shard(ShardRecord::Mark { .. })));
        last.map_or(Version(0), |frame| frame.version).max(self.fenced_through)
    }
}

/// The streams merged by version up to `frontier`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FollowerMerge {
    /// The highest version through which every stream is complete (V5'): a follower serves a read at it.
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

/// Merges `reads`, one per stream, home's among them, from above `after`, up to the frontier `marks` prove every stream
/// complete through (V5'): a stream with no frame above `after` reaches `after`, which the caller has folded. Refuses a
/// stream out of version order, and two streams holding one version: both break V1, which no follower repairs.
pub fn merge_streams(reads: &[StreamRead], marks: &Marks, after: Version) -> Result<FollowerMerge> {
    merge_streams_over(reads, marks, after, None)
}

/// [`merge_streams`] over the streams of `scope` alone (SHARD-v2 R58): the frontier is the version the Marks prove those
/// streams complete through, so a stalled stream outside `scope` holds nothing back, and only frames of `scope` are merged.
/// `None` is every stream. A stream of `scope` that `reads` omits is a stream the caller did not read, which the frontier
/// treats as reaching nothing above `after`.
pub fn merge_streams_over(
    reads: &[StreamRead], marks: &Marks, after: Version, scope: Option<&std::collections::BTreeSet<ShardId>>,
) -> Result<FollowerMerge> {
    let selected = |shard: &ShardId| scope.is_none_or(|scope| scope.contains(shard));
    let reached = reads.iter().filter(|read| selected(&read.shard)).map(|read| (read.shard, read.reached().max(after))).collect();
    let frontier = marks.frontier(&reached, after);
    let mut frames = Vec::new();
    for read in reads {
        if read.frames.windows(2).any(|pair| pair[0].version >= pair[1].version) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, format!("Stream {} is out of version order", read.shard.0)));
        }
        if !selected(&read.shard) { continue; }
        frames.extend(read.frames.iter().filter(|frame| after < frame.version && frame.version <= frontier).map(|frame| (read.shard, frame.clone())));
    }
    frames.sort_by_key(|(_, frame)| frame.version);
    if frames.windows(2).any(|pair| pair[0].1.version == pair[1].1.version) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Two streams hold one version"));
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

/// The assigned follower's merge of this database's streams across the logs they live in.
#[async_trait::async_trait]
pub trait MergeCore: Send + Sync {
    /// The assigned follower's merge of this database's streams across the logs they live in (SHARD-v1 §4, V5, §9
    /// "Moving a shard to stage 2"), from above `after`: home's stream and every stream still in home's log read from
    /// home's log, and each stream that moved to its own database read across home's log through its `Stream` and its
    /// own log, through a reader seat on it ([`crate::ShardDatabases::reader`]). Each
    /// stream is proven complete by its own frames or by a `Place` that bumped its epoch ([`fences`]); a version lease's
    /// void counts as such a fence through the new home's beacon, a frame of every moved stream above the old lease, so
    /// it needs no record of its own. In stage 1 every stream is read from home's log, and at N = 1 home's alone.
    async fn follower_merge(&self, owner: &std::sync::Arc<()>, after: Version) -> Result<FollowerMerge>;
    /// [`Self::follower_merge`] with the shards' own databases read through `databases`.
    async fn follower_merge_with(
        &self, owner: &std::sync::Arc<()>, databases: &dyn crate::ShardDatabases, after: Version,
    ) -> Result<FollowerMerge>;
    /// [`Self::follower_merge_with`] over the streams of `scope` alone (SHARD-v2 R58): only those shards' own databases are
    /// read, and the frontier is bounded by their complete-through, so a feed over the places of some owners never waits on, or
    /// reads, the log of a shard that owns none of them. Home's log is always read, since it holds the Marks and the fences.
    /// `None` is every stream.
    async fn follower_merge_over(
        &self, owner: &std::sync::Arc<()>, databases: &dyn crate::ShardDatabases, after: Version,
        scope: Option<&std::collections::BTreeSet<ShardId>>,
    ) -> Result<FollowerMerge>;
}

#[async_trait::async_trait]
impl MergeCore for rtdb_writer::WriterCore {
    async fn follower_merge(&self, owner: &std::sync::Arc<()>, after: Version) -> Result<FollowerMerge> {
        let databases = self.shard_databases()?;
        self.follower_merge_with(owner, databases.as_ref(), after).await
    }

    async fn follower_merge_with(
        &self, owner: &std::sync::Arc<()>, databases: &dyn crate::ShardDatabases, after: Version,
    ) -> Result<FollowerMerge> {
        self.follower_merge_over(owner, databases, after, None).await
    }

    async fn follower_merge_over(
        &self, owner: &std::sync::Arc<()>, databases: &dyn crate::ShardDatabases, after: Version,
        scope: Option<&std::collections::BTreeSet<ShardId>>,
    ) -> Result<FollowerMerge> {
        let state = self.follower_state(owner)?;
        let placement = state.transactions.head().meta.shard_placement().clone();
        let log = self.segment_log();
        let (_, retained) = log.read_retained(state.head, |at, bytes| crate::write::records::decode_placed(&log, at, bytes)).await?;
        let (home, mark_frames) = split_home_streams(retained)?;
        let fenced = fences(&home);
        // Marks are read in append order, independently of the stream merged for row changes.
        let marks = Marks::read(&mark_frames, MarkVector::of_placement(&placement));
        let everything = Version(u64::MAX);
        let mut reads = vec![StreamRead {
            shard: ShardId::HOME, frames: home.into_iter().filter(|frame| frame.version > after).collect(), fenced_through: Version(0),
        }];
        let shards: Vec<ShardId> = placement.shards()
            .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty())
            .filter(|shard| scope.is_none_or(|scope| scope.contains(shard))).collect();
        for shard in shards {
            let own = placement.stream_of(shard)
                .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A placed shard's stream lives in a database of its own"))?;
            let reader = databases.reader(own.database()).await?;
            let frames = crate::own_tail(reader.as_ref(), shard, after, everything).await?;
            reads.push(StreamRead { shard, frames, fenced_through: fenced.get(&shard).copied().unwrap_or(Version(0)) });
        }
        merge_streams_over(&reads, &marks, after, scope)
    }
}

fn split_home_streams(
    retained: impl IntoIterator<Item = rtdb_log::segment_log::Retained<rtdb_log::segment_log::Entry<Record>>>,
) -> Result<(Vec<CommittedFrame>, Vec<CommittedFrame>)> {
    use rtdb_history::frame_header::FrameStream;
    let mut home = Vec::new();
    let mut marks = Vec::new();
    for rtdb_log::segment_log::Retained { at, entry, .. } in retained {
        let version = entry.coordinates.version(at)?;
        let mark = matches!(entry.record, Record::Shard(ShardRecord::Mark { .. }));
        let frame = CommittedFrame { version, lsn: at, record: entry.record, sections: entry.sections };
        match entry.coordinates.stream {
            FrameStream::Home => {
                if mark {
                    marks.push(frame.clone());
                }
                home.push(frame);
            }
            FrameStream::Control => {
                if mark {
                    marks.push(frame);
                }
            }
            FrameStream::Shard { .. } => {}
        }
    }
    Ok((home, marks))
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Lsn;
    use rtdb_shard_proof::record::{CopyKind, HolderSlots, Share, ShareKind};

    /// One share of an `Xact` at `v` coordinated by `coordinator` (R87 X.37.1): the coordinator's is its Coordinator share,
    /// every other a Holder at slots around `v`.
    fn share(v: u64, coordinator: u32, shard: u32, payload: Vec<u8>) -> Share {
        let kind = if shard == coordinator {
            ShareKind::Coordinator
        } else {
            ShareKind::Holder(HolderSlots { held_at: Version(v - 1), terminal_at: Version(v + 2) })
        };
        Share { kind, hold: None, shard: ShardId(shard), payload, sections: Vec::new() }
    }

    fn frame(version: u64, record: ShardRecord) -> CommittedFrame {
        CommittedFrame::record(Version(version), Lsn(version), Record::Shard(record))
    }

    /// The Marks of a log whose newest Mark, at `w`, lists no grant.
    fn through(w: u64) -> Marks { Marks::newest(Some(MarkVector { time_floor: None, w: Version(w), last_grant: Default::default() })) }

    fn read(shard: u32, frames: Vec<CommittedFrame>) -> StreamRead {
        StreamRead { shard: ShardId(shard), frames, fenced_through: Version(0) }
    }

    /// X10: the transaction is emitted once, each participant's writes from the coordinator's `Xact`, whether or not the
    /// participant's copy is in yet.
    #[test]
    fn a_merge_takes_each_participants_writes_from_the_xact_once_with_or_without_its_copy() {
        let xact = frame(11, ShardRecord::Xact {
            v: 10, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit,
            writes: vec![share(10, 1, 0, vec![7]), share(10, 1, 1, vec![8]), share(10, 1, 2, vec![])],
            scoped: None,
        });
        let copy = frame(12, ShardRecord::Copy { v: 10, kind: CopyKind::Xact { share: vec![7], sections: Vec::new() } });
        let without = merge_streams(&[read(0, vec![]), read(1, vec![xact.clone()])], &through(20), Version(0)).unwrap();
        assert_eq!(without.shares(), vec![(Version(10), ShardId(0), vec![7]), (Version(10), ShardId(1), vec![8])],
            "the participant's writes come from the Xact while its copy is absent");
        let with = merge_streams(&[read(0, vec![copy]), read(1, vec![xact])], &through(20), Version(0)).unwrap();
        assert_eq!(with.shares(), without.shares(), "and once its copy is in, they are emitted once, not twice");
    }

    /// SHARD-v2 R58: the frontier of a merge over some streams is what the Marks prove those streams complete through. Fixtures are
    /// guesses (unrun): shard 2 has not reached its grant at 18, shard 1 has.
    #[test]
    fn a_merge_over_one_shard_s_stream_is_not_held_back_by_a_stalled_other_shard() {
        use rtdb_shard_proof::record::{LastGrant, MarkGrant};
        let grant = |shard: u32, version: u64| MarkGrant { shard: ShardId(shard), version, owed: None };
        let home = vec![frame(20, ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 20, lease_v: 0, lease_t: 0, lease_r: 0, last_grant: LastGrant::Full(vec![grant(1, 18), grant(2, 18)]), home_epoch: 0, fold: [0; 32] })];
        let marks = Marks::read(&home, None);
        let void = |version: u64| frame(version, ShardRecord::Copy { v: version - 1, kind: CopyKind::Void });
        let reads = [read(0, home), read(1, vec![void(18)]), read(2, vec![])];
        assert_eq!(merge_streams(&reads, &marks, Version(0)).unwrap().frontier, Version(0), "shard 2 reached nothing: the whole line stops");
        let one = std::collections::BTreeSet::from([ShardId(1)]);
        let scoped = merge_streams_over(&reads, &marks, Version(0), Some(&one)).unwrap();
        assert_eq!(scoped.frontier, Version(20), "shard 1 reached its grant: its places are complete through the Mark");
        assert!(scoped.frames.iter().all(|(shard, _)| *shard == ShardId(1)), "only the selected stream's frames are merged");
        let both = std::collections::BTreeSet::from([ShardId(1), ShardId(2)]);
        assert_eq!(merge_streams_over(&reads, &marks, Version(0), Some(&both)).unwrap().frontier, Version(0), "selecting the stalled shard stops it");
    }

    #[test]
    fn a_refused_transaction_feeds_nothing() {
        let refused = frame(11, ShardRecord::Xact {
            v: 10, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Refuse,
            writes: vec![share(10, 1, 0, vec![]), share(10, 1, 1, vec![])],
            scoped: None,
        });
        let merged = merge_streams(&[read(0, vec![]), read(1, vec![refused])], &through(20), Version(0)).unwrap();
        assert!(merged.shares().is_empty());
    }

    #[test]
    fn the_frontier_is_what_home_s_marks_prove_and_an_idle_shard_needs_no_frame_of_its_own() {
        use rtdb_shard_proof::record::{LastGrant, MarkGrant};
        let mark = |version: u64, w: u64, last_grant: LastGrant| frame(version, ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w, lease_v: 0, lease_t: 0, lease_r: 0, last_grant, home_epoch: 0, fold: [0; 32] });
        let grant = |shard: u32, version: u64| MarkGrant { shard: ShardId(shard), version, owed: None };
        let plain = |version: u64| frame(version, ShardRecord::Prepare { shard: ShardId(9), database: uuid::Uuid::nil(), capacity: 16 });
        // Shard 2 wrote at 5 and is idle; shard 1 wrote at 18. Home's Mark at 20 lists both.
        let home = vec![plain(3), mark(11, 11, LastGrant::Full(vec![grant(1, 8), grant(2, 5)])), mark(20, 20, LastGrant::Delta(vec![grant(1, 18)]))];
        let marks = Marks::read(&home, None);
        let reads = [read(0, home), read(1, vec![frame(8, ShardRecord::Copy { v: 7, kind: rtdb_shard_proof::record::CopyKind::Void })]), read(2, vec![frame(5, ShardRecord::Copy { v: 4, kind: rtdb_shard_proof::record::CopyKind::Void })])];
        assert_eq!(merge_streams(&reads, &marks, Version(0)).unwrap().frontier, Version(11), "shard 1 has not reached 18: only the Mark at 11 proves anything");
        let mut caught_up = reads.to_vec();
        caught_up[1].frames.push(frame(18, ShardRecord::Copy { v: 17, kind: rtdb_shard_proof::record::CopyKind::Void }));
        assert_eq!(merge_streams(&caught_up, &marks, Version(0)).unwrap().frontier, Version(20),
            "idle shard 2 holds nothing above 5, and shard 1 reached 18: the Mark at 20 proves both");
        assert_eq!(merge_streams(&caught_up, &Marks::default(), Version(0)).unwrap().frontier, Version(0), "no Mark, no frontier");
    }
}
